#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CN/US Macro & Liquidity collector with cross-source validation & freshness grading.

Features:
  1. Cross-validates CN 5Y/10Y/2Y bond yields: bond_zh_us_rate vs bond_china_yield (tol 5 bps).
  2. Computes CN-US 10Y spread & US 10Y-2Y spread.
  3. Explicitly parses & sorts Chinese month labels descending (avoids picking 2008-01!).
  4. Grades every metric: matched / single_source / diff_warn / stale_warn / missing.
  5. Writes meta/macro_latest.json & SQLite table macro_events (WAL + retry + 120s alarm).
"""
from __future__ import annotations

import json
import math
import os
import re
import signal
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
OUT_JSON = ROOT / "meta" / "macro_latest.json"
PAUSE_ALL = ROOT / "meta" / "_locks" / "PAUSE_ALL"


def _alarm(signum, frame):
    raise TimeoutError("ingest_macro_cn_us exceeded 120s deadline")


def _f(v) -> float | None:
    try:
        if v is None:
            return None
        x = float(v)
        return None if (math.isnan(x) or math.isinf(x)) else round(x, 4)
    except Exception:
        return None


def _parse_cn_ym(s: str) -> str:
    s = str(s or "").strip()
    m = re.match(r"(\d{4})\D+(\d{1,2})", s)
    if m:
        return f"{m.group(1)}-{int(m.group(2)):02d}"
    m2 = re.match(r"(\d{4})(\d{2})$", s)
    if m2:
        return f"{m2.group(1)}-{m2.group(2)}"
    return s[:10]


def _days_old(date_str: str | None) -> int | None:
    if not date_str:
        return None
    ds = str(date_str)[:10]
    for fmt in ("%Y-%m-%d", "%Y-%m"):
        try:
            dt = datetime.strptime(ds, fmt)
            return max(0, (datetime.now() - dt).days)
        except Exception:
            pass
    return None


def _grade(date_str: str | None, max_stale_days: int, base_status: str = "single_source") -> str:
    age = _days_old(date_str)
    if age is None:
        return "missing"
    if age > max_stale_days:
        return "stale_warn"
    return base_status


def collect_all() -> list[dict]:
    import akshare as ak

    now = datetime.now(CST)
    start_ymd = (now - timedelta(days=90)).strftime("%Y%m%d")
    end_ymd = now.strftime("%Y%m%d")
    items: list[dict] = []

    # 1. CN & US Treasury Yields (cross-validated: bond_zh_us_rate vs bond_china_yield)
    cn10_a = cn5_a = cn2_a = us10 = us2 = bond_date = None
    cn10_b = cn5_b = cn2_b = b_date = None
    try:
        df_a = ak.bond_zh_us_rate(start_date=start_ymd)
        if df_a is not None and len(df_a):
            df_a = df_a.dropna(subset=["日期"]).sort_values("日期")
            r = df_a.iloc[-1]
            bond_date = str(r.get("日期"))[:10]
            cn2_a = _f(r.get("中国国债收益率2年"))
            cn5_a = _f(r.get("中国国债收益率5年"))
            cn10_a = _f(r.get("中国国债收益率10年"))
            us2 = _f(r.get("美国国债收益率2年"))
            us10 = _f(r.get("美国国债收益率10年"))
    except Exception as e:
        print(f"[warn] bond_zh_us_rate: {e}")

    try:
        df_b = ak.bond_china_yield(start_date=start_ymd, end_date=end_ymd)
        if df_b is not None and len(df_b):
            sub = df_b[df_b["曲线名称"].astype(str).str.contains("中债国债", na=False)].copy()
            if len(sub):
                sub = sub.sort_values("日期")
                r = sub.iloc[-1]
                b_date = str(r.get("日期"))[:10]
                cn5_b = _f(r.get("5年"))
                cn10_b = _f(r.get("10年"))
                cn2_b = _f(r.get("2年"))
    except Exception as e:
        print(f"[warn] bond_china_yield: {e}")

    def _add_bond_pair(key, name, va, vb):
        diff = round(abs(va - vb), 4) if (va is not None and vb is not None) else None
        if va is not None and vb is not None:
            st = "matched" if diff <= 0.05 else "diff_warn"
            srcs = "bond_zh_us_rate + bond_china_yield"
        elif va is not None:
            st, srcs = "single_source", "bond_zh_us_rate"
        elif vb is not None:
            st, srcs = "single_source", "bond_china_yield"
        else:
            st, srcs = "missing", "-"
        st = _grade(bond_date or b_date, 10, st) if st != "missing" else st
        items.append({
            "key": key, "region": "CN", "name": name,
            "value": va if va is not None else vb, "unit": "%",
            "date": bond_date or b_date, "check_status": st,
            "diff": diff, "sources": srcs,
            "note": f"中债曲线={vb}%" if vb is not None else "",
        })

    _add_bond_pair("CN10Y", "中国10年国债收益率", cn10_a, cn10_b)
    _add_bond_pair("CN5Y", "中国5年国债收益率", cn5_a, cn5_b)
    _add_bond_pair("CN2Y", "中国2年国债收益率", cn2_a, cn2_b)

    items.append({
        "key": "US10Y", "region": "US", "name": "美国10年国债收益率",
        "value": us10, "unit": "%", "date": bond_date,
        "check_status": _grade(bond_date, 10, "single_source") if us10 is not None else "missing",
        "diff": None, "sources": "akshare.bond_zh_us_rate", "note": "全球资产定价锚",
    })
    items.append({
        "key": "US2Y", "region": "US", "name": "美国2年国债收益率",
        "value": us2, "unit": "%", "date": bond_date,
        "check_status": _grade(bond_date, 10, "single_source") if us2 is not None else "missing",
        "diff": None, "sources": "akshare.bond_zh_us_rate", "note": "敏感于美联储加息/降息预期",
    })

    if cn10_a is not None and us10 is not None:
        sp = round((cn10_a - us10) * 100, 1)
        items.append({
            "key": "CN_US_10Y_SPREAD", "region": "CROSS", "name": "中美10Y利差(中-美)",
            "value": sp, "unit": "bps", "date": bond_date,
            "check_status": _grade(bond_date, 10, "matched" if cn10_b is not None else "single_source"),
            "diff": None, "sources": "derived(CN10Y-US10Y)", "note": "负值走阔=人民币与外资承压",
        })
    if us10 is not None and us2 is not None:
        sp_us = round((us10 - us2) * 100, 1)
        items.append({
            "key": "US_10Y_2Y_SPREAD", "region": "US", "name": "美债10Y-2Y利差",
            "value": sp_us, "unit": "bps", "date": bond_date,
            "check_status": _grade(bond_date, 10, "single_source"),
            "diff": None, "sources": "derived(US10Y-US2Y)", "note": "负值=倒挂",
        })

    # 2. China LPR (1Y / 5Y)
    try:
        df = ak.macro_china_lpr()
        if df is not None and len(df):
            df = df.sort_values("TRADE_DATE")
            r = df.iloc[-1]
            prev = df.iloc[-2] if len(df) > 1 else None
            d = str(r.get("TRADE_DATE"))[:10]
            for col, key, nm in (("LPR1Y", "CN_LPR1Y", "中国1年期LPR"), ("LPR5Y", "CN_LPR5Y", "中国5年期LPR")):
                val = _f(r.get(col))
                pv = _f(prev.get(col)) if prev is not None else None
                jump_warn = (val is not None and pv is not None and abs(val - pv) > 0.5)
                st = "diff_warn" if jump_warn else _grade(d, 45, "single_source")
                items.append({
                    "key": key, "region": "CN", "name": nm,
                    "value": val, "prev_value": pv, "unit": "%", "date": d,
                    "check_status": st, "diff": None,
                    "sources": "akshare.macro_china_lpr", "note": "每月20日发布",
                })
    except Exception as e:
        print(f"[warn] macro_china_lpr: {e}")

    # 3. China PMI (sort explicitly descending by parsed YYYY-MM)
    try:
        df = ak.macro_china_pmi()
        if df is not None and len(df):
            df = df.copy()
            df["_ym"] = df["月份"].apply(_parse_cn_ym)
            df = df.sort_values("_ym")
            r = df.iloc[-1]
            prev = df.iloc[-2] if len(df) > 1 else None
            ym = r["_ym"]
            for col, key, nm in (("制造业-指数", "CN_PMI_MFG", "中国制造业PMI"), ("非制造业-指数", "CN_PMI_SVC", "中国非制造业PMI")):
                val = _f(r.get(col))
                pv = _f(prev.get(col)) if prev is not None else None
                items.append({
                    "key": key, "region": "CN", "name": nm,
                    "value": val, "prev_value": pv, "unit": "", "date": ym,
                    "check_status": _grade(ym, 55, "single_source"),
                    "diff": None, "sources": "akshare.macro_china_pmi", "note": "50为荣枯线",
                })
    except Exception as e:
        print(f"[warn] macro_china_pmi: {e}")

    # 4. China M2 / M1 YoY
    try:
        df = ak.macro_china_money_supply()
        if df is not None and len(df):
            df = df.copy()
            df["_ym"] = df["月份"].apply(_parse_cn_ym)
            df = df.sort_values("_ym")
            r = df.iloc[-1]
            ym = r["_ym"]
            for col, key, nm in (
                ("货币和准货币(M2)-同比增长", "CN_M2_YOY", "中国M2同比"),
                ("货币(M1)-同比增长", "CN_M1_YOY", "中国M1同比"),
            ):
                val = _f(r.get(col))
                items.append({
                    "key": key, "region": "CN", "name": nm,
                    "value": val, "unit": "%", "date": ym,
                    "check_status": _grade(ym, 55, "single_source"),
                    "diff": None, "sources": "akshare.macro_china_money_supply", "note": "宽货币/活化度观察",
                })
    except Exception as e:
        print(f"[warn] macro_china_money_supply: {e}")

    # 5. China Social Financing (shrzgm) - honestly graded for staleness
    try:
        df = ak.macro_china_shrzgm()
        if df is not None and len(df):
            df = df.copy()
            df["_ym"] = df["月份"].apply(_parse_cn_ym)
            df = df.sort_values("_ym")
            r = df.iloc[-1]
            ym = r["_ym"]
            items.append({
                "key": "CN_SHRZG", "region": "CN", "name": "中国社融增量",
                "value": _f(r.get("社会融资规模增量")), "unit": "亿元", "date": ym,
                "check_status": _grade(ym, 65, "single_source"),
                "diff": None, "sources": "akshare.macro_china_shrzgm", "note": "接口若滞后会自动标黄",
            })
    except Exception as e:
        print(f"[warn] macro_china_shrzgm: {e}")

    # 6. Jin10-backed CN CPI/PPI & US NFP/Unemployment/CPI (strictly pick latest non-NaN + stale check)
    def _add_jin10(fn_name, key, region, name, unit, max_days, val_col="今值", date_col="日期"):
        try:
            fn = getattr(ak, fn_name, None)
            if not fn:
                return
            df = fn()
            if df is None or not len(df):
                return
            if val_col not in df.columns:
                val_col = "现值" if "现值" in df.columns else df.columns[2]
            if date_col not in df.columns:
                date_col = "时间" if "时间" in df.columns else df.columns[0]
            valid = df.dropna(subset=[val_col]).copy()
            if not len(valid):
                return
            valid = valid.sort_values(date_col)
            r = valid.iloc[-1]
            d = str(r.get(date_col))[:10]
            val = _f(r.get(val_col))
            pv = _f(r.get("前值")) if "前值" in valid.columns else None
            st = _grade(d, max_days, "single_source")
            items.append({
                "key": key, "region": region, "name": name,
                "value": val, "prev_value": pv, "unit": unit, "date": d,
                "check_status": st, "diff": None,
                "sources": f"akshare.{fn_name}",
                "note": "接口历史停更需留意" if st == "stale_warn" else "",
            })
        except Exception as e:
            print(f"[warn] {fn_name}: {e}")

    _add_jin10("macro_china_cpi_yearly", "CN_CPI_YOY", "CN", "中国CPI同比", "%", 60)
    _add_jin10("macro_china_ppi_yearly", "CN_PPI_YOY", "CN", "中国PPI同比", "%", 60)
    _add_jin10("macro_usa_non_farm", "US_NFP", "US", "美国非农就业人数", "万人", 50)
    _add_jin10("macro_usa_unemployment_rate", "US_UNEMP", "US", "美国失业率", "%", 50)
    _add_jin10("macro_usa_cpi_yoy", "US_CPI_YOY", "US", "美国CPI同比", "%", 60, val_col="现值", date_col="时间")

    return items


def _save_db(items: list[dict], updated_at: str) -> None:
    for attempt in range(5):
        con = None
        try:
            con = sqlite3.connect(DB, timeout=60)
            con.execute("PRAGMA journal_mode=WAL;")
            con.execute("PRAGMA busy_timeout=60000;")
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS macro_events (
                    key TEXT,
                    date TEXT,
                    region TEXT,
                    name TEXT,
                    value REAL,
                    unit TEXT,
                    check_status TEXT,
                    sources TEXT,
                    updated_at TEXT,
                    PRIMARY KEY (key, date)
                )
                """
            )
            con.executemany(
                "INSERT OR REPLACE INTO macro_events(key,date,region,name,value,unit,check_status,sources,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                [
                    (x["key"], str(x.get("date") or ""), x["region"], x["name"], x.get("value"), x["unit"], x["check_status"], x["sources"], updated_at)
                    for x in items
                    if x.get("value") is not None and x.get("date")
                ],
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


def main() -> int:
    if PAUSE_ALL.exists():
        print("PAUSED_ALL: skipping ingest_macro_cn_us")
        return 0
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm)
        signal.alarm(120)

    updated_at = datetime.now(CST).isoformat(timespec="seconds")
    items = collect_all()
    summary = {
        "updated_at": updated_at,
        "count": len(items),
        "matched": sum(1 for x in items if x["check_status"] == "matched"),
        "single_source": sum(1 for x in items if x["check_status"] == "single_source"),
        "stale_warn": sum(1 for x in items if x["check_status"] == "stale_warn"),
        "diff_warn": sum(1 for x in items if x["check_status"] == "diff_warn"),
        "items": items,
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    _save_db(items, updated_at)
    print(json.dumps({k: v for k, v in summary.items() if k != "items"}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
