#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Fetch 15-30d trends for A-share Core/Hot Sectors (Tencent ETF proxies) & Futures daily history.

Zero push2 rate-limit dependency. Hard 120s watchdog + WAL + PAUSE_ALL support.
"""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
SEC_OUT = ROOT / "meta" / "sectors_latest.json"
PAUSE_ALL = ROOT / "meta" / "_locks" / "PAUSE_ALL"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

# (code, name, group: 'core'|'hot')
SECTORS = [
    # 常规核心板块
    ("512800", "银行", "core"),
    ("510880", "红利", "core"),
    ("512880", "证券", "core"),
    ("512690", "白酒", "core"),
    ("512010", "医药", "core"),
    ("516160", "新能源", "core"),
    ("512400", "有色", "core"),
    ("512660", "军工", "core"),
    ("512200", "房地产", "core"),
    # 热门弹性题材
    ("512480", "半导体", "hot"),
    ("515070", "人工智能", "hot"),
    ("515880", "通信算力", "hot"),
    ("159995", "芯片", "hot"),
    ("516510", "云计算", "hot"),
    ("515790", "光伏", "hot"),
    ("159755", "电池", "hot"),
]

CN_FUT_MAP = [
    ("AU0", "AU0"), ("AG0", "AG0"), ("CU0", "CU0"), ("AL0", "AL0"),
    ("LC0", "LC0"), ("SC0", "SC0"), ("I0", "I0"), ("RB0", "RB0"),
    ("JM0", "JM0"), ("EC0", "EC0"), ("LH0", "LH0"), ("M0", "M0"),
    ("C0", "C0"), ("SR0", "SR0"),
]

GL_FUT_MAP = [
    ("GC", "COMEX_GC"), ("SI", "COMEX_SI"), ("CL", "WTI"), ("OIL", "BRENT"),
    ("NG", "NG"), ("CAD", "LME_CU"), ("XAU", "XAU"), ("XAG", "XAG"),
    ("NQ", "NQ"), ("ES", "ES"), ("YM", "YM"), ("CHA50CFD", "A50"),
]


def _alarm(signum, frame):
    raise TimeoutError("ingest_sectors_and_fut_hist exceeded 120s deadline")


def _f(v) -> float | None:
    try:
        return round(float(v), 4)
    except Exception:
        return None


def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB, timeout=60)
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("PRAGMA busy_timeout=60000;")
    return con


def _upsert_bars(rows: list[tuple]) -> None:
    if not rows:
        return
    for attempt in range(5):
        con = None
        try:
            con = _connect()
            con.executemany(
                "INSERT OR REPLACE INTO bars_daily(market,symbol,date,open,high,low,close,volume,amount,adj_close,source) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            con.commit()
            return
        except sqlite3.OperationalError as e:
            if "locked" not in str(e).lower():
                raise
            time.sleep(2 * (attempt + 1))
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass


def fetch_sectors() -> list[dict]:
    items = []
    db_rows = []
    for code, name, grp in SECTORS:
        prefix = "sh" if code.startswith(("5", "6")) else "sz"
        sym = f"{prefix}{code}"
        url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={sym},day,,,30,qfq"
        try:
            req = Request(url, headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"})
            with urlopen(req, timeout=10) as r:
                obj = json.loads(r.read().decode("utf-8", "replace"))
            node = ((obj.get("data") or {}).get(sym)) or {}
            bars = node.get("qfqday") or node.get("day") or []
            if len(bars) < 2:
                continue
            closes = [float(b[2]) for b in bars]
            for b in bars:
                if len(b) >= 6:
                    db_rows.append(("CN_SECTOR", code, str(b[0])[:10], _f(b[1]), _f(b[3]), _f(b[4]), _f(b[2]), _f(b[5]), None, _f(b[2]), "tencent.etf"))
            last_c = closes[-1]
            pct_1d = round((last_c - closes[-2]) / closes[-2] * 100, 2) if closes[-2] else 0.0
            pct_5d = round((last_c - closes[-6]) / closes[-6] * 100, 2) if len(closes) >= 6 and closes[-6] else None
            pct_15d = round((last_c - closes[-16]) / closes[-16] * 100, 2) if len(closes) >= 16 and closes[-16] else None
            items.append({
                "market": "CN_SECTOR",
                "symbol": code,
                "name": name,
                "group": grp,
                "date": str(bars[-1][0])[:10],
                "close": round(last_c, 3),
                "pct_1d": pct_1d,
                "pct_5d": pct_5d,
                "pct_15d": pct_15d,
                "spark": [round(x, 3) for x in closes[-15:]],
            })
        except Exception as e:
            print(f"[sector warn] {code} {name}: {e}")
    _upsert_bars(db_rows)
    return items


def fetch_futures_history() -> tuple[int, int]:
    import akshare as ak

    rows_cn = []
    ok_cn = 0
    for sina_sym, our_sym in CN_FUT_MAP:
        try:
            df = ak.futures_zh_daily_sina(symbol=sina_sym)
            if df is None or not len(df):
                continue
            tail = df.tail(35)
            for _, r in tail.iterrows():
                d = str(r.get("date"))[:10]
                cl = _f(r.get("close"))
                if d and cl is not None:
                    rows_cn.append(("FUT_CN", our_sym, d, _f(r.get("open")), _f(r.get("high")), _f(r.get("low")), cl, _f(r.get("volume")), None, cl, f"sina.fut:{sina_sym}"))
            ok_cn += 1
        except Exception as e:
            print(f"[fut_cn warn] {sina_sym}: {type(e).__name__}")
    _upsert_bars(rows_cn)

    rows_gl = []
    ok_gl = 0
    for sina_sym, our_sym in GL_FUT_MAP:
        try:
            df = ak.futures_foreign_hist(symbol=sina_sym)
            if df is None or not len(df):
                continue
            tail = df.tail(35)
            for _, r in tail.iterrows():
                d = str(r.get("date"))[:10]
                cl = _f(r.get("close"))
                if d and cl is not None:
                    rows_gl.append(("FUT_GL", our_sym, d, _f(r.get("open")), _f(r.get("high")), _f(r.get("low")), cl, _f(r.get("volume")), None, cl, f"sina.fut_gl:{sina_sym}"))
            ok_gl += 1
        except Exception as e:
            print(f"[fut_gl warn] {sina_sym}: {type(e).__name__}")
    _upsert_bars(rows_gl)
    return ok_cn, ok_gl


def main() -> int:
    if PAUSE_ALL.exists():
        print("PAUSED_ALL: skipping ingest_sectors_and_fut_hist")
        return 0
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm)
        signal.alarm(120)

    secs = fetch_sectors()
    out = {
        "updated_at": datetime.now(CST).isoformat(timespec="seconds"),
        "count": len(secs),
        "hot": sorted([x for x in secs if x["group"] == "hot"], key=lambda x: abs(x.get("pct_5d") or 0), reverse=True),
        "core": [x for x in secs if x["group"] == "core"],
    }
    SEC_OUT.parent.mkdir(parents=True, exist_ok=True)
    SEC_OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    ok_cn, ok_gl = fetch_futures_history()
    print(f"DONE sectors={len(secs)} fut_cn_hist={ok_cn}/{len(CN_FUT_MAP)} fut_gl_hist={ok_gl}/{len(GL_FUT_MAP)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
