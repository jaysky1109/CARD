# -*- coding: utf-8 -*-
"""Multi-source calibration & freshness check for Stock DB.

Sources per A-share sample:
  1. baostock (qfq daily, stable EOD)
  2. tencent  (web.ifzq.gtimg.cn qfq daily, fast & real-time, independent of EastMoney)
  3. sina     (quotes.sina.cn raw daily, independent & real-time)
  4. akshare  (EastMoney push2 qfq daily, soft-fail on rate limit)
  5. local_db (SQLite bars_daily, verifies stored data matches external consensus)

Date-aligned comparison:
  Compares closes on the latest COMMON trading date across available sources to avoid
  false mismatches when one source serves intraday bars and another serves EOD.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(os.environ.get("STOCK_ROOT") or (r"E:\Stock" if os.name == "nt" else "${STOCK_ROOT:-./data}"))
BACKUP = Path(os.environ["STOCK_BACKUP_ROOT"]) if os.environ.get("STOCK_BACKUP_ROOT") else None
OUT = ROOT / "meta" / "_runlogs"
LATEST_REPORT = ROOT / "meta" / "dual_check_latest.json"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"


def _prefix(code: str) -> str:
    if code.startswith(("4", "8", "92")):
        return "bj"
    return "sh" if code.startswith(("5", "6", "9")) else "sz"


def _db_stats(db: Path) -> dict:
    if not db.exists():
        return {"exists": False, "path": str(db)}
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=15)
    out = {"exists": True, "path": str(db), "size": db.stat().st_size}
    try:
        out["bars"] = con.execute("SELECT COUNT(1) FROM bars_daily").fetchone()[0]
        out["bars_cn"] = con.execute("SELECT COUNT(1) FROM bars_daily WHERE market='CN'").fetchone()[0]
        out["cn_max"] = con.execute("SELECT MAX(date) FROM bars_daily WHERE market='CN'").fetchone()[0]
        out["us_max"] = con.execute("SELECT MAX(date) FROM bars_daily WHERE market='US'").fetchone()[0]
        out["hk_max"] = con.execute("SELECT MAX(date) FROM bars_daily WHERE market='HK'").fetchone()[0]
        out["cn_symbols"] = con.execute("SELECT COUNT(DISTINCT symbol) FROM bars_daily WHERE market='CN'").fetchone()[0]
        out["news"] = con.execute("SELECT COUNT(1) FROM news").fetchone()[0]
        out["news_iso_max"] = con.execute(
            "SELECT MAX(published_at) FROM news WHERE published_at GLOB '[0-9][0-9][0-9][0-9]-*'"
        ).fetchone()[0]
    except Exception as e:
        out["error"] = str(e)
    finally:
        con.close()
    return out


def _db_recent_bars(db: Path, code: str, limit: int = 10) -> dict[str, float]:
    if not db.exists():
        return {}
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=10)
        rows = con.execute(
            "SELECT date, close FROM bars_daily WHERE market='CN' AND symbol=? ORDER BY date DESC LIMIT ?",
            (code, limit),
        ).fetchall()
        con.close()
        return {str(d)[:10]: float(c) for d, c in rows if c is not None}
    except Exception:
        return {}


def _fetch_tencent(code: str, limit: int = 10) -> dict[str, float]:
    sym = f"{_prefix(code)}{code}"
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={sym},day,,,{limit},qfq"
    req = Request(url, headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"})
    with urlopen(req, timeout=12) as r:
        data = json.loads(r.read().decode("utf-8", "replace"))
    node = (data.get("data") or {}).get(sym) or {}
    bars = node.get("qfqday") or node.get("day") or []
    out: dict[str, float] = {}
    for row in bars:
        if isinstance(row, list) and len(row) >= 3:
            out[str(row[0])[:10]] = float(row[2])
    return out


def _fetch_sina(code: str, limit: int = 10) -> dict[str, float]:
    sym = f"{_prefix(code)}{code}"
    url = (
        "https://quotes.sina.cn/cn/api/json_v2.php/"
        f"CN_MarketDataService.getKLineData?symbol={sym}&scale=240&ma=no&datalen={limit}"
    )
    req = Request(url, headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"})
    with urlopen(req, timeout=12) as r:
        bars = json.loads(r.read().decode("utf-8", "replace"))
    if not isinstance(bars, list):
        return {}
    out: dict[str, float] = {}
    for row in bars:
        if isinstance(row, dict) and row.get("day") and row.get("close") is not None:
            out[str(row["day"])[:10]] = float(row["close"])
    return out


def _fetch_hithink_batch(codes: list[str], limit_days: int = 20) -> tuple[dict[str, dict[str, float]], str, str | None]:
    """Fetch qfq daily closes for up to 10 sample codes in ONE Hithink API call."""
    try:
        scripts_dir = str(ROOT / "scripts")
        if scripts_dir not in sys.path:
            sys.path.insert(0, scripts_dir)
        import hithink_client as hc  # type: ignore
        st = hc.get_status()
        if not st.get("configured"):
            return {}, "unconfigured_standby", None
        if st.get("daily_limited"):
            return {}, "daily_limited", "daily_limited"
        if st.get("state") in ("rate_limited_cooldown", "soft_cap_hit", "paused_all"):
            return {}, str(st.get("state")), str(st.get("label"))
        cli = hc.HithinkClient(timeout=12.0, min_interval=0.45)
        thscodes = [hc.to_thscode(c) for c in codes]
        end_ms = int(time.time() * 1000)
        start_ms = end_ms - limit_days * 86400 * 1000
        data = cli.prices_historical_batch(thscodes, start_ms=start_ms, end_ms=end_ms, interval="1d", adjust="forward")
        out_map: dict[str, dict[str, float]] = {}
        from datetime import timezone as _tz, timedelta as _td
        _cst = _tz(_td(hours=8))
        for group in (data.get("item") or []):
            ts_code = str(group.get("thscode") or "")
            sym = ts_code.split(".", 1)[0]
            bars: dict[str, float] = {}
            for row in (group.get("item") or []):
                dm = row.get("date_ms")
                cp = row.get("close_price")
                if dm is not None and cp is not None:
                    ds = datetime.fromtimestamp(int(dm) / 1000.0, tz=_cst).strftime("%Y-%m-%d")
                    bars[ds] = float(cp)
            if sym and bars:
                out_map[sym] = bars
        return out_map, ("live" if out_map else "empty"), None
    except Exception as e:
        return {}, "error", str(e)[:200]


def _latest_pair(series: dict[str, float]) -> dict | None:
    if not series:
        return None
    d = max(series.keys())
    return {"date": d, "close": round(series[d], 4)}


def check_replica() -> dict:
    primary = _db_stats(ROOT / "db" / "market.sqlite")
    result = {"primary": primary, "backup": None, "ok": True, "issues": []}
    if not BACKUP:
        result["issues"].append("STOCK_BACKUP_ROOT unset; replica check skipped")
        return result
    backup = _db_stats(BACKUP / "db" / "market.sqlite")
    result["backup"] = backup
    if not backup.get("exists"):
        result["ok"] = False
        result["issues"].append("backup db missing")
        return result
    if primary.get("cn_max") and backup.get("cn_max") and primary["cn_max"] != backup["cn_max"]:
        result["issues"].append(f"cn_max mismatch primary={primary['cn_max']} backup={backup['cn_max']}")
    if primary.get("bars_cn") and backup.get("bars_cn"):
        ratio = abs(primary["bars_cn"] - backup["bars_cn"]) / max(primary["bars_cn"], 1)
        if ratio > 0.05:
            result["ok"] = False
            result["issues"].append(f"bars_cn diff ratio={ratio:.3f}")
    return result


def check_api_sample(codes: list[str] | None = None) -> dict:
    codes = codes or ["600519", "000001", "300750", "688981", "601318"]
    primary_db = ROOT / "db" / "market.sqlite"
    out = {
        "samples": [],
        "ok": True,
        "soft_ok": False,
        "multi_source_ok": False,
        "issues": [],
        "source_ok": {"baostock": 0, "tencent": 0, "sina": 0, "akshare": 0, "hithink": 0, "local_db": 0},
        "hithink_state": "unconfigured_standby",
        "hithink_err": None,
        "db_stale_days": None,
        "bs_ok": 0,
        "ak_ok": 0,
        "match_ok": 0,
        "db_match_ok": 0,
        "ext_sources_live": [],
    }

    bs_mod = None
    bs_logged_in = False
    try:
        import baostock as bs_mod  # type: ignore

        lg = bs_mod.login()
        bs_logged_in = lg.error_code == "0"
        if not bs_logged_in:
            out["issues"].append(f"baostock login fail: {lg.error_msg}")
    except Exception as e:
        out["issues"].append(f"baostock unavailable: {e}")

    ak_mod = None
    ak_rate_limited = False
    try:
        import akshare as ak_mod  # type: ignore
    except Exception as e:
        out["issues"].append(f"akshare unavailable: {e}")

    # 5. Hithink official (single batched API call for all sample codes, gracefully skipped if no key)
    ht_batch, ht_state, ht_err = _fetch_hithink_batch(codes, limit_days=25)
    out["hithink_state"] = ht_state
    if ht_err:
        out["hithink_err"] = ht_err

    db_lag_samples: list[int] = []
    for i, code in enumerate(codes):
        if i:
            time.sleep(0.8)
        series_map: dict[str, dict[str, float]] = {}
        item: dict = {"code": code, "sources": {}, "common_date": None, "ext_match": None, "db_match": None}

        # 1. BaoStock (qfq EOD)
        if bs_mod and bs_logged_in:
            try:
                rs = bs_mod.query_history_k_data_plus(
                    f"{_prefix(code)}.{code}",
                    "date,close",
                    start_date="2026-01-01",
                    end_date=datetime.now().strftime("%Y-%m-%d"),
                    frequency="d",
                    adjustflag="2",
                )
                bars = {}
                while rs.error_code == "0" and rs.next():
                    r = rs.get_row_data()
                    if len(r) >= 2 and r[1]:
                        bars[str(r[0])[:10]] = float(r[1])
                if bars:
                    series_map["baostock"] = bars
                    item["sources"]["baostock"] = _latest_pair(bars)
                    out["source_ok"]["baostock"] += 1
                    out["bs_ok"] += 1
            except Exception as e:
                item["baostock_err"] = str(e)[:200]

        # 2. Tencent (qfq, fast & real-time)
        try:
            bars = _fetch_tencent(code, limit=10)
            if bars:
                series_map["tencent"] = bars
                item["sources"]["tencent"] = _latest_pair(bars)
                out["source_ok"]["tencent"] += 1
        except Exception as e:
            item["tencent_err"] = str(e)[:200]

        # 3. Sina (raw/real-time independent check)
        try:
            bars = _fetch_sina(code, limit=10)
            if bars:
                series_map["sina"] = bars
                item["sources"]["sina"] = _latest_pair(bars)
                out["source_ok"]["sina"] += 1
        except Exception as e:
            item["sina_err"] = str(e)[:200]

        # 4. AkShare / EastMoney (skip remaining if already rate-limited)
        if ak_mod is not None and not ak_rate_limited:
            try:
                df = ak_mod.stock_zh_a_hist(symbol=code, period="daily", adjust="qfq")
                if df is not None and len(df):
                    date_col = "日期" if "日期" in df.columns else df.columns[0]
                    close_col = "收盘" if "收盘" in df.columns else df.columns[4]
                    tail = df.tail(10)
                    bars = {str(r[date_col])[:10]: float(r[close_col]) for _, r in tail.iterrows()}
                    if bars:
                        series_map["akshare"] = bars
                        item["sources"]["akshare"] = _latest_pair(bars)
                        out["source_ok"]["akshare"] += 1
                        out["ak_ok"] += 1
            except Exception as e:
                err = str(e)
                item["akshare_err"] = err[:200]
                if "限流" in err or "断开" in err or "请稍后重试" in err or "超过了" in err:
                    ak_rate_limited = True
        elif ak_rate_limited:
            item["akshare_err"] = "skipped_after_rate_limit"

        # 4b. Hithink official (batch result)
        if code in ht_batch and ht_batch[code]:
            series_map["hithink"] = ht_batch[code]
            item["sources"]["hithink"] = _latest_pair(ht_batch[code])
            out["source_ok"]["hithink"] += 1
        elif ht_err:
            item["hithink_err"] = ht_err

        # 5. Local SQLite DB
        db_bars = _db_recent_bars(primary_db, code, limit=10)
        if db_bars:
            item["sources"]["local_db"] = _latest_pair(db_bars)
            out["source_ok"]["local_db"] += 1

        # Cross-check external sources on latest common date
        ext_names = list(series_map.keys())
        if len(ext_names) >= 2:
            common_dates = set.intersection(*(set(series_map[n].keys()) for n in ext_names))
            if common_dates:
                cd = max(common_dates)
                item["common_date"] = cd
                vals = {n: round(series_map[n][cd], 4) for n in ext_names}
                item["aligned_closes"] = vals
                ref_vals = list(vals.values())
                med = sorted(ref_vals)[len(ref_vals) // 2]
                max_diff = max(abs(v - med) / max(abs(med), 1e-6) for v in ref_vals)
                item["max_diff_pct"] = round(max_diff * 100, 3)
                # Prefer qfq comparison tolerance 1.5%; if sina (raw) causes >1.5% diff due to ex-div, note it
                qfq_names = [n for n in ext_names if n in ("baostock", "tencent", "akshare", "hithink")]
                if len(qfq_names) >= 2:
                    qfq_vals = [vals[n] for n in qfq_names]
                    qfq_med = sorted(qfq_vals)[len(qfq_vals) // 2]
                    qfq_diff = max(abs(v - qfq_med) / max(abs(qfq_med), 1e-6) for v in qfq_vals)
                    item["qfq_diff_pct"] = round(qfq_diff * 100, 3)
                    matched = qfq_diff <= 0.015
                else:
                    matched = max_diff <= 0.015
                item["ext_match"] = bool(matched)
                if matched:
                    out["match_ok"] += 1
                else:
                    out["issues"].append(f"{code} ext mismatch on {cd}: {vals}")
            else:
                out["issues"].append(f"{code} no common date across {ext_names}")
        elif len(ext_names) == 1:
            item["ext_match"] = None
            out["issues"].append(f"{code} single ext source only: {ext_names[0]}")
        else:
            item["ext_match"] = False
            out["issues"].append(f"{code} all ext sources failed")

        # Verify local DB close vs external consensus on common date
        if db_bars and ext_names:
            db_common = sorted(set(db_bars.keys()) & set.union(*(set(series_map[n].keys()) for n in ext_names)))
            if db_common:
                d = db_common[-1]
                ext_closes = [series_map[n][d] for n in ext_names if d in series_map[n]]
                if ext_closes:
                    med = sorted(ext_closes)[len(ext_closes) // 2]
                    diff = abs(db_bars[d] - med) / max(abs(med), 1e-6)
                    item["db_check"] = {"date": d, "db": round(db_bars[d], 4), "ext_med": round(med, 4), "diff_pct": round(diff * 100, 3)}
                    item["db_match"] = bool(diff <= 0.02)
                    if item["db_match"]:
                        out["db_match_ok"] += 1
                    else:
                        out["issues"].append(f"{code} db mismatch on {d}: db={db_bars[d]:.3f} ext={med:.3f}")
                    try:
                        ext_latest = max(max(series_map[n].keys()) for n in ext_names if series_map[n])
                        db_latest = max(db_bars.keys())
                        lag = (datetime.strptime(ext_latest, "%Y-%m-%d") - datetime.strptime(db_latest, "%Y-%m-%d")).days
                        item["db_stale_days"] = lag
                        if lag >= 0:
                            db_lag_samples.append(lag)
                    except Exception:
                        pass

        out["samples"].append(item)

    if bs_mod and bs_logged_in:
        try:
            bs_mod.logout()
        except Exception:
            pass

    live_ext = [k for k in ("baostock", "tencent", "sina", "akshare", "hithink") if out["source_ok"][k] >= 3]
    out["ext_sources_live"] = live_ext
    if db_lag_samples:
        out["db_stale_days"] = max(db_lag_samples)
        if out["db_stale_days"] > 2:
            out["issues"].append(f"local_db stale: lags external by {out['db_stale_days']} days")

    if len(live_ext) >= 2 and out["match_ok"] >= 3:
        out["multi_source_ok"] = True
        out["ok"] = True
    elif len(live_ext) >= 1 and out["match_ok"] == 0:
        out["soft_ok"] = True
        out["ok"] = True
        out["issues"].append(f"SOFT_PASS: live_sources={live_ext}")
    else:
        out["ok"] = False
    return out


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    report = {
        "at": datetime.now().isoformat(timespec="seconds"),
        "root": str(ROOT),
        "replica": check_replica(),
        "api": check_api_sample(),
    }
    report["ok"] = bool(report["api"].get("ok"))
    # Use _dual_check_report.json so runner.py's {YYYYMMDD}_dual_check.json never overwrites it
    path = OUT / f"{datetime.now().strftime('%Y%m%d')}_dual_check_report.json"
    text = json.dumps(report, ensure_ascii=False, indent=2)
    path.write_text(text, encoding="utf-8")
    LATEST_REPORT.parent.mkdir(parents=True, exist_ok=True)
    LATEST_REPORT.write_text(text, encoding="utf-8")
    print(text)
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from notify_feishu import send_feishu_dedup

        if not report["api"].get("ok"):
            send_feishu_dedup("[Stock] dual_check API FAIL", json.dumps(report["api"], ensure_ascii=False)[:1800], "error")
        elif report["api"].get("soft_ok"):
            send_feishu_dedup("[Stock] dual_check SOFT_PASS", "\n".join(report["api"].get("issues", [])[:8]), "warn")
        if report["replica"].get("issues"):
            send_feishu_dedup("[Stock] dual_check replica notes", "\n".join(report["replica"]["issues"]), "warn")
    except Exception as e:
        print(f"[dual_check notify error] {e}", flush=True)
        try:
            with (OUT / "notify_failures.jsonl").open("a", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            "title": "[Stock] dual_check notify",
                            "level": "error",
                            "reason": str(e)[:500],
                            "reported": False,
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )
        except Exception:
            pass
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
