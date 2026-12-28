# -*- coding: utf-8 -*-
"""Ingest A-share indices (10y), global indices (3y), FX & bonds (3y)."""
from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path

from stock_root import get_root
import pandas as pd

ROOT = get_root()
DB = ROOT / "db" / "market.sqlite"

A_INDEX = {
    "000001": "上证指数",
    "399001": "深证成指",
    "399006": "创业板指",
    "000300": "沪深300",
    "000016": "上证50",
    "000905": "中证500",
    "000852": "中证1000",
    "000688": "科创50",
}
YF_GLOBAL = {
    "us": {"^GSPC": "SPX", "^IXIC": "NASDAQ", "^DJI": "DJI", "^VIX": "VIX"},
    "jp": {"^N225": "Nikkei225"},
    "kr": {"^KS11": "KOSPI"},
    "eu": {"^STOXX50E": "EuroStoxx50", "^GDAXI": "DAX", "^FTSE": "FTSE100"},
    "hk": {"^HSI": "HSI"},
}
YF_FX = {
    "USDCNY=X": "USDCNY",
    "USDCNH=X": "USDCNH",
    "DX-Y.NYB": "DXY",
    "EURUSD=X": "EURUSD",
    "USDJPY=X": "USDJPY",
}
YF_RATES = {"^TNX": "US10Y", "^IRX": "US13W", "^TYX": "US30Y"}


def _f(x):
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        return float(x)
    except Exception:
        return None


def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB, timeout=60)
    try:
        con.execute("PRAGMA journal_mode=WAL;")
        con.execute("PRAGMA busy_timeout=60000;")
        con.execute("PRAGMA synchronous=NORMAL;")
    except Exception:
        pass
    return con


def _exec_retry(sql: str, params, many: bool = False) -> None:
    last_err = None
    for attempt in range(5):
        con = None
        try:
            con = _connect()
            if many:
                con.executemany(sql, params)
            else:
                con.execute(sql, params)
            con.commit()
            return
        except sqlite3.OperationalError as e:
            last_err = e
            if "locked" not in str(e).lower() and "busy" not in str(e).lower():
                raise
            time.sleep(2 * (attempt + 1))
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
    if last_err:
        raise last_err


def log(job: str, ok: bool, detail: str) -> None:
    now = datetime.now().isoformat(timespec="seconds")
    try:
        _exec_retry(
            "INSERT INTO ingest_log(job,started_at,finished_at,ok,detail) VALUES(?,?,?,?,?)",
            (job, now, now, int(ok), detail[:4000]),
        )
    except Exception as e:
        print(f"[log-warn] {e}", flush=True)


def upsert_bars(rows) -> None:
    if not rows:
        return
    _exec_retry(
        "INSERT OR REPLACE INTO bars_daily(market,symbol,date,open,high,low,close,volume,amount,adj_close,source) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        rows,
        many=True,
    )


def upsert_series(rows) -> None:
    if not rows:
        return
    _exec_retry(
        "INSERT OR REPLACE INTO series_daily(series,date,value,meta,source) VALUES(?,?,?,?,?)",
        rows,
        many=True,
    )


def _index_bs_code(sym: str) -> str:
    """沪深指数代码 -> baostock 代码。"""
    return ("sh." if sym.startswith("0") else "sz.") + sym


def ingest_ashare_index_10y() -> int:
    """A股指数：baostock 主源，akshare 回退。baostock 不受东财 push2 限流影响。"""
    import akshare as ak
    import baostock as bs

    end = datetime.now().strftime("%Y%m%d")
    start = (datetime.now() - timedelta(days=365 * 10 + 30)).strftime("%Y%m%d")
    start_iso = f"{start[:4]}-{start[4:6]}-{start[6:]}"
    end_iso = f"{end[:4]}-{end[4:6]}-{end[6:]}"
    out_dir = ROOT / "ashare" / "index"
    out_dir.mkdir(parents=True, exist_ok=True)
    cols = ["日期", "开盘", "收盘", "最高", "最低", "成交量", "成交额", "振幅", "涨跌幅", "涨跌额", "换手率"]
    n = 0
    tried = []

    bs.login()
    try:
        for sym, name in A_INDEX.items():
            rows = []
            src = None
            # 主源：baostock
            try:
                rs = bs.query_history_k_data_plus(
                    _index_bs_code(sym),
                    "date,open,close,high,low,volume,amount",
                    start_date=start_iso,
                    end_date=end_iso,
                    frequency="d",
                )
                vals = []
                while rs.error_code == "0" and rs.next():
                    vals.append(rs.get_row_data())
                if vals:
                    prev = None
                    for v in vals:
                        close = _f(v[2])
                        chg = None if close is None or prev in (None, 0) else round(close - prev, 4)
                        pct = None if chg is None else round(chg / prev * 100, 4)
                        rows.append((v[0], _f(v[1]), close, _f(v[3]), _f(v[4]), _f(v[5]), _f(v[6]), None, pct, chg, None))
                        prev = close
                    src = "baostock.index"
            except Exception as e:
                tried.append(f"{sym}:bs:{type(e).__name__}")
                print("bs fail", sym, e)

            # 回退：akshare push2（限流时可能失败）
            if not rows:
                try:
                    df = ak.index_zh_a_hist(symbol=sym, period="daily", start_date=start, end_date=end)
                    if df is not None and not df.empty:
                        for c in cols:
                            if c not in df.columns:
                                df[c] = None
                        rows = [tuple(x) for x in df[cols].itertuples(index=False, name=None)]
                        src = "akshare.index_zh_a_hist"
                except Exception as e:
                    tried.append(f"{sym}:ak:{type(e).__name__}")
                    print("ak fail", sym, e)

            if not rows:
                tried.append(f"{sym}:EMPTY")
                continue

            pd.DataFrame(rows, columns=cols).to_csv(out_dir / f"{sym}_{name}.csv", index=False, encoding="utf-8-sig")
            # Store A-share indices under CN_INDEX so codes like 000001/000016 never overwrite stocks in CN
            bars = [("CN_INDEX", sym, r[0], r[1], r[3], r[4], r[2], r[5], r[6], r[2], src) for r in rows]
            upsert_bars(bars)
            n += len(bars)
            print("A-index", sym, len(bars), src)
            time.sleep(0.2)
    finally:
        bs.logout()
    log("ashare_index_10y", bool(n), f"rows={n};tried={tried[:12]}")
    return n


def ingest_yf_map(mapping: dict, market_key: str, years: int = 3) -> int:
    import yfinance as yf

    start = (datetime.now() - timedelta(days=365 * years + 20)).strftime("%Y-%m-%d")
    rows = []
    for ticker, name in mapping.items():
        try:
            df = yf.download(ticker, start=start, progress=False, auto_adjust=False)
        except Exception as e:
            print("yf fail", ticker, e)
            continue
        if df is None or df.empty:
            print("empty", ticker)
            continue
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = [c[0] for c in df.columns]
        if market_key in ("fx", "rates"):
            out = ROOT / "macro" / ("fx" if market_key == "fx" else "bonds")
        else:
            out = ROOT / "global" / market_key
        out.mkdir(parents=True, exist_ok=True)
        df.to_csv(out / f"{name}.csv", encoding="utf-8-sig")
        for dt, r in df.iterrows():
            d = pd.Timestamp(dt).strftime("%Y-%m-%d")
            rows.append(
                (
                    market_key.upper(),
                    name,
                    d,
                    _f(r.get("Open")),
                    _f(r.get("High")),
                    _f(r.get("Low")),
                    _f(r.get("Close")),
                    _f(r.get("Volume")),
                    None,
                    _f(r.get("Adj Close", r.get("Close"))),
                    f"yfinance:{ticker}",
                )
            )
        print(market_key, name, len(df))
        time.sleep(0.25)
    if rows:
        upsert_bars(rows)
    log(f"yf_{market_key}", bool(rows), f"rows={len(rows)}" + (";EMPTY_ALL" if not rows else ""))
    return len(rows)


def ingest_cn_bonds() -> int:
    import akshare as ak

    rows = []
    tried = []
    start = (datetime.now() - timedelta(days=365 * 3)).strftime("%Y%m%d")
    end = datetime.now().strftime("%Y%m%d")
    for fn_name in ("bond_china_yield", "bond_zh_us_rate"):
        fn = getattr(ak, fn_name, None)
        if not fn:
            tried.append(fn_name + ":missing")
            continue
        try:
            if fn_name == "bond_zh_us_rate":
                df = fn(start_date=start)
            else:
                df = fn(start_date=start, end_date=end)
            path = ROOT / "macro" / "bonds" / f"{fn_name}.csv"
            path.parent.mkdir(parents=True, exist_ok=True)
            df.to_csv(path, index=False, encoding="utf-8-sig")
            date_col = None
            for c in df.columns:
                if "日期" in str(c) or "date" in str(c).lower():
                    date_col = c
                    break
            if date_col is None:
                date_col = df.columns[0]
            for _, r in df.iterrows():
                d = str(r[date_col])[:10]
                for c in df.columns:
                    if c == date_col:
                        continue
                    try:
                        val = float(r[c])
                    except Exception:
                        continue
                    rows.append((f"{fn_name}:{c}", d, val, None, f"akshare.{fn_name}"))
            print("bonds", fn_name, len(df))
        except Exception as e:
            tried.append(f"{fn_name}:{e}")
            print("bond fail", fn_name, e)
    if rows:
        upsert_series(rows)
    log("cn_bonds", bool(rows), json.dumps(tried, ensure_ascii=False)[:1500])
    return len(rows)


def main() -> None:
    if not DB.exists():
        from init_db import main as init_main

        init_main()
    print("== A-share index 10y ==")
    ingest_ashare_index_10y()
    print("== global 3y ==")
    for k, mp in YF_GLOBAL.items():
        ingest_yf_map(mp, k, years=3)
    print("== fx 3y ==")
    ingest_yf_map(YF_FX, "fx", years=3)
    print("== us rates 3y ==")
    ingest_yf_map(YF_RATES, "rates", years=3)
    print("== cn bonds ==")
    ingest_cn_bonds()
    print("DONE markets")


if __name__ == "__main__":
    main()
