# -*- coding: utf-8 -*-
"""Ingest near-10y A-share daily bars via baostock (full market) or AkShare subset.

Default: baostock all A shares (slow, resumable). Use --hs300 for HS300 only first.
"""
from __future__ import annotations

import argparse
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path

from stock_root import get_root
import pandas as pd

ROOT = get_root()
DB = ROOT / "db" / "market.sqlite"
OUT = ROOT / "ashare" / "daily"
STATE = ROOT / "meta" / "ashare_daily_state.json"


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


def upsert_bars(rows) -> None:
    if not rows:
        return
    last_err = None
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
    con = None
    try:
        con = _connect()
        now = datetime.now().isoformat(timespec="seconds")
        con.execute(
            "INSERT INTO ingest_log(job,started_at,finished_at,ok,detail) VALUES(?,?,?,?,?)",
            (job, now, now, int(ok), detail[:4000]),
        )
        con.commit()
    except Exception as e:
        print(f"[log-warn] {e}", flush=True)
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass


def load_hs300_codes() -> list[str]:
    import akshare as ak

    df = ak.index_stock_cons_csindex(symbol="000300")
    col = "成分券代码" if "成分券代码" in df.columns else df.columns[0]
    codes = [str(x).zfill(6) for x in df[col].tolist()]
    return codes


def code_to_bs(code: str) -> str:
    return ("sh." if code.startswith(("5", "6", "9")) else "sz.") + code


def ingest_baostock(codes: list[str] | None = None, years: int = 10, days: int | None = None) -> int:
    import baostock as bs

    OUT.mkdir(parents=True, exist_ok=True)
    STATE.parent.mkdir(parents=True, exist_ok=True)
    end = datetime.now().strftime("%Y-%m-%d")
    if days and days > 0:
        start = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    else:
        start = (datetime.now() - timedelta(days=365 * years + 40)).strftime("%Y-%m-%d")

    lg = bs.login()
    if lg.error_code != "0":
        raise RuntimeError(f"baostock login failed: {lg.error_msg}")

    if codes is None:
        rs = bs.query_stock_basic()
        data = []
        while rs.error_code == "0" and rs.next():
            data.append(rs.get_row_data())
        # code, code_name, ipoDate, outDate, type, status
        codes_bs = []
        for row in data:
            if len(row) < 6:
                continue
            if row[4] != "1":  # stock
                continue
            if row[5] != "1":  # listed
                continue
            codes_bs.append(row[0])
    else:
        codes_bs = [code_to_bs(c) for c in codes]

    done = 0
    rows_total = 0
    try:
        for i, code in enumerate(codes_bs):
            rs = bs.query_history_k_data_plus(
                code,
                "date,code,open,high,low,close,volume,amount,adjustflag",
                start_date=start,
                end_date=end,
                frequency="d",
                adjustflag="2",  # forward
            )
            data = []
            while rs.error_code == "0" and rs.next():
                data.append(rs.get_row_data())
            if not data:
                continue
            cols = rs.fields
            df = pd.DataFrame(data, columns=cols)
            sym = code.split(".")[-1]
            path = OUT / f"{sym}.csv"
            if days and days > 0 and path.exists():
                try:
                    old = pd.read_csv(path, dtype={"date": str})
                    df = pd.concat([old, df], ignore_index=True).drop_duplicates(subset=["date"], keep="last")
                    df = df.sort_values("date").reset_index(drop=True)
                except Exception:
                    pass
            df.to_csv(path, index=False, encoding="utf-8-sig")
            # Incremental mode only upserts the freshly fetched window into SQLite
            db_df = pd.DataFrame(data, columns=cols) if (days and days > 0) else df
            rows = []
            for _, r in db_df.iterrows():
                rows.append(
                    (
                        "CN",
                        sym,
                        str(r["date"])[:10],
                        _f(r["open"]),
                        _f(r["high"]),
                        _f(r["low"]),
                        _f(r["close"]),
                        _f(r["volume"]),
                        _f(r["amount"]),
                        _f(r["close"]),
                        "baostock.qfq",
                    )
                )
            upsert_bars(rows)
            rows_total += len(rows)
            done += 1
            if done % 50 == 0:
                print(f"progress {done}/{len(codes_bs)} rows={rows_total}")
                STATE.write_text(
                    json_dumps({"done": done, "total": len(codes_bs), "rows": rows_total}),
                    encoding="utf-8",
                )
            time.sleep(0.05)
    finally:
        bs.logout()

    log("ashare_daily", True, f"stocks={done} rows={rows_total}")
    print("DONE ashare_daily", done, rows_total)
    return rows_total


def json_dumps(obj) -> str:
    import json

    return json.dumps(obj, ensure_ascii=False, indent=2)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hs300", action="store_true", help="only HS300 constituents")
    ap.add_argument("--years", type=int, default=10)
    ap.add_argument("--days", type=int, default=None, help="incremental mode: only fetch last N calendar days")
    args = ap.parse_args()
    if not DB.exists():
        from init_db import main as init_main

        init_main()
    codes = load_hs300_codes() if args.hs300 else None
    if args.hs300:
        print("HS300 codes", len(codes))
    if args.days:
        print(f"Incremental mode: last {args.days} days")
    ingest_baostock(codes=codes, years=args.years, days=args.days)


if __name__ == "__main__":
    main()
