# -*- coding: utf-8 -*-
"""Lightweight real-time snapshot & daily bar collector for Resource Futures & Global Anchors.

Uses Sina Finance quote API (hq.sinajs.cn) — zero API keys, independent of EastMoney,
~20MB RAM, <5s runtime, hard timeout watchdog via signal.alarm(120).

Markets stored cleanly:
  - FUT_GL: A50, Nasdaq/S&P/Dow futures, Brent/WTI crude, Natural Gas, COMEX Gold/Silver, LME Copper
  - FUT_CN: SHFE/DCE/GFEX/INE main continuous (AU/AG/CU/AL/LC/SC/I/RB/JM/EC/LH/M/C/SR)
"""
from __future__ import annotations

import json
import os
import re
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
OUT_JSON = ROOT / "meta" / "futures_latest.json"
PAUSE_ALL = ROOT / "meta" / "_locks" / "PAUSE_ALL"
PAUSE_FUT = ROOT / "meta" / "_dead_letter" / "PAUSE_futures_snap"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

# (sina_code, market, symbol, display_name, category)
CONTRACTS = [
    # Global pricing anchors for A-shares
    ("hf_CHA50CFD", "FUT_GL", "A50", "富时中国A50期指", "anchor"),
    ("hf_NQ", "FUT_GL", "NQ", "纳斯达克100期指", "anchor"),
    ("hf_ES", "FUT_GL", "ES", "标普500期指", "anchor"),
    ("hf_YM", "FUT_GL", "YM", "道琼斯期指", "anchor"),
    # Global energy & metals
    ("hf_OIL", "FUT_GL", "BRENT", "布伦特原油", "energy"),
    ("hf_CL", "FUT_GL", "WTI", "WTI原油", "energy"),
    ("hf_NG", "FUT_GL", "NG", "美天然气", "energy"),
    ("hf_GC", "FUT_GL", "COMEX_GC", "COMEX黄金", "metal"),
    ("hf_XAU", "FUT_GL", "XAU", "伦敦金", "metal"),
    ("hf_SI", "FUT_GL", "COMEX_SI", "COMEX白银", "metal"),
    ("hf_XAG", "FUT_GL", "XAG", "伦敦银", "metal"),
    ("hf_CAD", "FUT_GL", "LME_CU", "伦铜", "metal"),
    # China domestic futures (main continuous)
    ("nf_SC0", "FUT_CN", "SC0", "上海原油主力", "energy"),
    ("nf_AU0", "FUT_CN", "AU0", "沪金主力", "metal"),
    ("nf_AG0", "FUT_CN", "AG0", "沪银主力", "metal"),
    ("nf_CU0", "FUT_CN", "CU0", "沪铜主力", "metal"),
    ("nf_AL0", "FUT_CN", "AL0", "沪铝主力", "metal"),
    ("nf_LC0", "FUT_CN", "LC0", "碳酸锂主力", "metal"),
    ("nf_I0", "FUT_CN", "I0", "铁矿石主力", "ferrous"),
    ("nf_RB0", "FUT_CN", "RB0", "螺纹钢主力", "ferrous"),
    ("nf_JM0", "FUT_CN", "JM0", "焦煤主力", "ferrous"),
    ("nf_EC0", "FUT_CN", "EC0", "集运欧线主力", "shipping"),
    ("nf_LH0", "FUT_CN", "LH0", "生猪主力", "agri"),
    ("nf_M0", "FUT_CN", "M0", "豆粕主力", "agri"),
    ("nf_C0", "FUT_CN", "C0", "玉米主力", "agri"),
    ("nf_SR0", "FUT_CN", "SR0", "白糖主力", "agri"),
]

LINE_RE = re.compile(r'var hq_str_([^=]+)="([^"]*)";')


def _alarm_handler(signum, frame):
    raise TimeoutError("ingest_futures_global exceeded hard 120s watchdog deadline")


def _f(val: str) -> float | None:
    try:
        v = float(val)
        return v if v != 0 else None
    except Exception:
        return None


def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB, timeout=60)
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("PRAGMA busy_timeout=60000;")
    con.execute("PRAGMA synchronous=NORMAL;")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS futures_quotes (
            market TEXT,
            symbol TEXT,
            name TEXT,
            category TEXT,
            price REAL,
            prev_close REAL,
            pct_chg REAL,
            open REAL,
            high REAL,
            low REAL,
            quote_time TEXT,
            fetched_at TEXT,
            source TEXT,
            PRIMARY KEY (market, symbol, quote_time)
        )
        """
    )
    return con


def fetch_all() -> dict[str, str]:
    codes = ",".join(c[0] for c in CONTRACTS)
    url = f"https://hq.sinajs.cn/list={codes}"
    req = Request(url, headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"})
    with urlopen(req, timeout=12) as r:
        text = r.read().decode("gbk", "replace")
    return {m.group(1): m.group(2) for m in LINE_RE.finditer(text)}


def parse_row(sina_code: str, raw: str, market: str, sym: str, name: str, cat: str, fetched_at: str) -> dict | None:
    if not raw:
        return None
    parts = raw.split(",")
    price = prev_close = op = hi = lo = None
    qtime = fetched_at[:19]
    if sina_code.startswith("hf_"):
        # hf format: price, ?, buy, sell, high, low, time, prev_close, open, ..., date, name
        if len(parts) < 13:
            return None
        price = _f(parts[0])
        hi = _f(parts[4])
        lo = _f(parts[5])
        prev_close = _f(parts[7])
        op = _f(parts[8])
        t_str = parts[6].strip()
        d_str = parts[12].strip()
        if d_str and t_str:
            qtime = f"{d_str} {t_str}"
    elif sina_code.startswith("nf_"):
        # nf format: name, time(HHMMSS), open, high, low, last_close, bid, ask, latest, prev_settle, ..., date(17)
        if len(parts) < 18:
            return None
        op = _f(parts[2])
        hi = _f(parts[3])
        lo = _f(parts[4])
        price = _f(parts[8]) or _f(parts[5])
        prev_close = _f(parts[10]) or _f(parts[5])
        t_raw = parts[1].strip().zfill(6)
        d_raw = parts[17].strip()
        if d_raw and len(t_raw) == 6:
            qtime = f"{d_raw} {t_raw[:2]}:{t_raw[2:4]}:{t_raw[4:6]}"
    if price is None:
        return None
    pct = round((price - prev_close) / prev_close * 100, 3) if prev_close else None
    return {
        "market": market,
        "symbol": sym,
        "name": name,
        "category": cat,
        "price": price,
        "prev_close": prev_close,
        "pct_chg": pct,
        "open": op,
        "high": hi,
        "low": lo,
        "quote_time": qtime,
        "fetched_at": fetched_at,
        "source": f"sina:{sina_code}",
    }


def main() -> int:
    if PAUSE_ALL.exists() or PAUSE_FUT.exists():
        print("PAUSED: skipping ingest_futures_global")
        return 0
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm_handler)
        signal.alarm(120)

    fetched_at = datetime.now(CST).isoformat(timespec="seconds")
    today = fetched_at[:10]
    raw_map = fetch_all()
    items = []
    for sina_code, market, sym, name, cat in CONTRACTS:
        rec = parse_row(sina_code, raw_map.get(sina_code, ""), market, sym, name, cat, fetched_at)
        if rec:
            items.append(rec)

    if not items:
        print("ERROR: no futures quotes parsed", file=sys.stderr)
        return 1

    last_err = None
    for attempt in range(5):
        con = None
        try:
            con = _connect()
            con.executemany(
                """
                INSERT OR REPLACE INTO futures_quotes(
                    market,symbol,name,category,price,prev_close,pct_chg,open,high,low,quote_time,fetched_at,source
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                [
                    (
                        r["market"], r["symbol"], r["name"], r["category"],
                        r["price"], r["prev_close"], r["pct_chg"],
                        r["open"], r["high"], r["low"],
                        r["quote_time"], r["fetched_at"], r["source"],
                    )
                    for r in items
                ],
            )
            # Also upsert daily snapshot into bars_daily under FUT_GL / FUT_CN
            con.executemany(
                """
                INSERT OR REPLACE INTO bars_daily(
                    market,symbol,date,open,high,low,close,volume,amount,adj_close,source
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """,
                [
                    (
                        r["market"], r["symbol"], today,
                        r["open"] or r["price"], r["high"] or r["price"], r["low"] or r["price"],
                        r["price"], None, None, r["price"], r["source"],
                    )
                    for r in items
                ],
            )
            con.commit()
            last_err = None
            break
        except sqlite3.OperationalError as e:
            last_err = e
            time.sleep(2 * (attempt + 1))
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
    if last_err:
        raise last_err

    summary = {
        "updated_at": fetched_at,
        "count": len(items),
        "total_configured": len(CONTRACTS),
        "items": items,
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"futures_snap ok: {len(items)}/{len(CONTRACTS)} saved at {fetched_at}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
