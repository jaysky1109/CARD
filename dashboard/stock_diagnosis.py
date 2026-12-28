#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Unified Stock Diagnosis Engine (0 Token, pure Python stdlib).

Integrates:
  1. All-A Market Breadth & Sentiment Gate (up_pct, McClellan oscillator, amount-weighted TRIN).
  2. Financial Statement Deep Diagnosis (lecture methodology):
     - Earnings quality (deducted profit ratio, investment/fair-value "paper" share, net-cash ratio with loss exemption, sales-cash ratio)
     - Inventory intensity & receivables vs revenue growth
     - Interest-bearing debt & implied loan interest rate penetration (auto-resolves low-rate + cash-rich loans)
     - CapEx / free cash flow & R&D conversion
     - Revenue seasonality (Q1-Q4 single-quarter average share & peak/trough diagnosis)
     - Aggregated Red-Flag Board (A/B/C/D grade) + valuation ruler
  3. V2 High-Win-Rate Short-Term & Mid-Term Decision Trees (regime gate + 1Y watermark + anti-chasing).
  4. Deep Diagnosis Panel:
     - 5-dimension factor score breakdown (/100) + classic pattern tags
     - 4 exact tomorrow closing trigger prices (MA5/MA10/MA20 + closed-form MACD flip critical price & flat-turn days)
     - Monthly MACD bull/bear context + 20-day volatility percentile gate
"""
from __future__ import annotations

import csv
import json
import math
import random
import sqlite3
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

CST = timezone(timedelta(hours=8))
_BREADTH_CACHE: dict = {"ts": 0.0, "data": None}
_MACRO_REGIME_CACHE: dict = {"ts": 0.0, "key": "", "data": None}
_FIN_CACHE: dict[str, tuple[float, dict]] = {}


def _sf(v) -> float | None:
    try:
        if v is None or v == "":
            return None
        x = float(str(v).replace(",", "").strip())
        return None if (math.isnan(x) or math.isinf(x)) else x
    except Exception:
        return None


def _yi(v: float | None, digits: int = 2) -> float | None:
    if v is None:
        return None
    return round(v / 1e8, digits)


def _ema_series(vals: list[float], period: int) -> list[float]:
    if not vals:
        return []
    a = 2.0 / (period + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(a * v + (1.0 - a) * out[-1])
    return out


def _bar_turnover(b: dict) -> float:
    """Return consistent turnover amount; avoids mixing shares (volume) with money (amount)."""
    amt = float(b.get("amount") or 0)
    if amt > 0:
        return amt
    vol = float(b.get("volume") or 0)
    cls = float(b.get("close") or 0)
    if vol > 0 and cls > 0:
        return vol * cls
    return vol


# ==============================================================================
# 1. All-A Market Breadth & Sentiment Gate (up_pct + McClellan + Amount TRIN)
# ==============================================================================
def compute_market_breadth(con: sqlite3.Connection | None, fund_codes: list[str], ttl_sec: int = 600) -> dict:
    now_ts = time.time()
    if _BREADTH_CACHE["data"] is not None and (now_ts - _BREADTH_CACHE["ts"]) < ttl_sec:
        return _BREADTH_CACHE["data"]
    if con is None or not fund_codes:
        return {"ok": False, "error": "数据准备中"}

    cands = sorted(c for c in fund_codes if len(c) == 6 and c.isdigit() and not c.startswith(("8", "4", "9")))
    if len(cands) < 100:
        cands = sorted(c for c in fund_codes if len(c) == 6 and c.isdigit())
    rng = random.Random(20261222)
    sample = sorted(rng.sample(cands, min(300, len(cands))))
    since = (datetime.now(CST) - timedelta(days=190)).strftime("%Y-%m-%d")

    # date -> [up_cnt, down_cnt, tot_cnt, lu_cnt, ld_cnt, up_amt, down_amt, sum_pct]
    day_map: dict[str, list[float]] = {}
    try:
        for sym in sample:
            rows = con.execute(
                "SELECT date, close, amount FROM bars_daily "
                "WHERE market='CN' AND symbol=? AND date>=? AND close IS NOT NULL ORDER BY date",
                (sym, since),
            ).fetchall()
            for i in range(1, len(rows)):
                d = rows[i][0]
                c, pc = _sf(rows[i][1]), _sf(rows[i - 1][1])
                if not c or not pc or pc <= 0:
                    continue
                amt = _sf(rows[i][2]) or 0.0
                pct = (c - pc) / pc * 100.0
                st = day_map.get(d)
                if st is None:
                    st = [0, 0, 0, 0, 0, 0.0, 0.0, 0.0]
                    day_map[d] = st
                st[2] += 1
                st[7] += pct
                if pct > 0.01:
                    st[0] += 1
                    st[5] += max(amt, 0.0)
                elif pct < -0.01:
                    st[1] += 1
                    st[6] += max(amt, 0.0)
                if pct >= 9.5:
                    st[3] += 1
                elif pct <= -9.5:
                    st[4] += 1
    except Exception as e:
        return {"ok": False, "error": str(e)}

    valid_dates = sorted(d for d, st in day_map.items() if st[2] >= 200)
    if len(valid_dates) < 20:
        return {"ok": False, "error": "有效交易日不足"}

    net_adv = []
    daily = []
    for d in valid_dates:
        up, dn, tot, lu, ld, uamt, damt, sp = day_map[d]
        up_pct = round(up / tot * 100.0, 1)
        dn_pct = round(dn / tot * 100.0, 1)
        avg_ret = round(sp / tot, 2)
        up_amt_pct = round(uamt / max(1.0, uamt + damt) * 100.0, 1)
        amt_breadth_diff = round(up_amt_pct - up_pct, 1)
        trin = None
        if up > 0 and dn > 0 and uamt > 0 and damt > 0:
            raw_trin = (up / dn) / (uamt / damt)
            trin = round(min(4.0, max(0.1, raw_trin)), 2)
        net_adv.append((up_pct - dn_pct) * 10.0)
        daily.append({
            "d": d,
            "up_pct": up_pct,
            "dn_pct": dn_pct,
            "up_amt_pct": up_amt_pct,
            "amt_breadth_diff": amt_breadth_diff,
            "avg_ret": avg_ret,
            "lu_est": int(lu),
            "ld_est": int(ld),
            "trin_amt": trin,
            "sample_n": int(tot),
        })

    ema19 = _ema_series(net_adv, 19)
    ema39 = _ema_series(net_adv, 39)
    for i, item in enumerate(daily):
        item["mcclellan"] = round(ema19[i] - ema39[i], 1)

    last = daily[-1]
    prev = daily[-2] if len(daily) >= 2 else last
    up_p = last["up_pct"]
    mc = last["mcclellan"]
    trin = last["trin_amt"]
    abd = last["amt_breadth_diff"]

    # Ice/hot triggers calibrated from NAS 1.5Y backtest
    flags = []
    if up_p <= 18.0:
        stage, lvl = "极度冰点（恐慌抛压集中）", "buy"
        advice = "全市场仅少数个股上涨，历史统计次日反抽概率超六成，切勿恐慌杀跌割肉，可观察低位错杀。"
        flags.append("涨家占比冰点")
    elif up_p >= 80.0:
        stage, lvl = "普涨高潮（次日易分歧）", "hold"
        advice = "全市场绝大多数股票普涨，说明资金活跃但次日容易分歧回吐，切忌开盘追高，等回踩再看。"
        flags.append("涨家占比高潮")
    elif mc <= -220:
        stage, lvl = "连续超卖（等待修复）", "buy"
        advice = "多日跌多涨少积累较深超卖，随时容易出现情绪修复反抽。"
        flags.append("麦克连深度超卖")
    elif up_p < 35.0:
        stage, lvl = "偏冷低迷（防守控仓）", "sell"
        advice = "赚钱效应偏弱，追强容易吃面，多看少动、耐心等待极端冰点或放量转强。"
    elif up_p >= 60.0:
        stage, lvl = "偏热活跃（择优低吸）", "watch"
        advice = "盘面水温较好，但仍建议遵守不追高原则，优先看低位蓄势标的。"
    else:
        stage, lvl = "常态震荡（结构分化）", "watch"
        advice = "盘面情绪处于中间区间（方向信号弱），重点看个股自身位置与防守价。"

    if trin is None:
        trin_status = "不适用（全涨/全跌分母为0）"
    elif trin < 0.85:
        trin_status = "承接偏强（资金向涨侧集中）"
    elif trin > 1.25:
        trin_status = "下跌侧吸金偏弱"
    else:
        trin_status = "结构正常"

    if abd >= 12.0 and up_p < 50.0:
        amt_breadth_label = "权重撑盘 / 疑似假红"
        flags.append("额价差偏大·防假红")
    elif abd >= 10.0:
        amt_breadth_label = "资金向少数权重集中"
    elif abd <= -12.0:
        amt_breadth_label = "小票普涨 / 权重不动"
    else:
        amt_breadth_label = "资金与家数分布均衡"

    if trin is not None:
        if trin < 0.55:
            flags.append("阿姆氏爆量承接")
        elif trin >= 1.8:
            flags.append("阿姆氏缩量失血")

    res = {
        "ok": True,
        "date": last["d"],
        "sample_n": last["sample_n"],
        "up_pct": up_p,
        "up_pct_prev": prev["up_pct"],
        "dn_pct": last["dn_pct"],
        "up_amt_pct": last["up_amt_pct"],
        "amt_breadth_diff": abd,
        "amt_breadth_label": amt_breadth_label,
        "avg_ret": last["avg_ret"],
        "lu_est": last["lu_est"],
        "ld_est": last["ld_est"],
        "mcclellan": mc,
        "trin_amt": trin,
        "trin_status": trin_status,
        "indep_group_note": "广度、额价差、阿姆氏均由涨跌家数与成交额推导，同向仅计 1 项独立证据，严禁重复计票。",
        "stage_label": stage,
        "stage_level": lvl,
        "advice": advice,
        "flags": flags,
        "note": f"基于 {last['sample_n']} 只代表性 A 股本地实时推算（涨停/跌停按样本折算，避免全表扫描卡顿）",
        "series": [{"d": x["d"], "v": x["up_pct"], "mc": x["mcclellan"]} for x in daily[-20:]],
    }
    _BREADTH_CACHE["ts"] = now_ts
    _BREADTH_CACHE["data"] = res
    return res


# ==============================================================================
# 2. Financial Statement Deep Diagnosis (Lecture Methodology)
# ==============================================================================
def _load_cn_csv_by_date(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    with path.open("r", encoding="utf-8-sig", errors="ignore") as f:
        for row in csv.DictReader(f):
            d = str(row.get("REPORT_DATE") or "")[:10]
            if d:
                row["_d"] = d
                out.append(row)
    out.sort(key=lambda r: r["_d"], reverse=True)
    return out


def _load_long_csv_by_date(path: Path, name_col: str) -> dict[str, dict[str, float]]:
    """Group long-format HK/US CSVs by REPORT_DATE[:10] (handles non-contiguous date order!)."""
    out: dict[str, dict[str, float]] = defaultdict(dict)
    if not path.exists():
        return out
    with path.open("r", encoding="utf-8-sig", errors="ignore") as f:
        for row in csv.DictReader(f):
            d = str(row.get("REPORT_DATE") or "")[:10]
            nm = str(row.get(name_col) or "").strip()
            val = _sf(row.get("AMOUNT"))
            if d and nm and val is not None:
                # Prefer non-zero / first seen
                if nm not in out[d]:
                    out[d][nm] = val
    return out


def _pick(d: dict, keys: list[str]) -> float | None:
    for k in keys:
        if k in d:
            v = _sf(d[k])
            if v is not None:
                return v
    return None


def _ann_factor(report_date: str) -> float:
    mmdd = report_date[5:10]
    if mmdd == "03-31":
        return 4.0
    if mmdd == "06-30":
        return 2.0
    if mmdd == "09-30":
        return 4.0 / 3.0
    return 1.0


def _fmt_report_label(d: str) -> str:
    mmdd = d[5:10]
    yr = d[:4]
    if mmdd == "03-31":
        return f"{yr}Q1"
    if mmdd == "06-30":
        return f"{yr}H1"
    if mmdd == "09-30":
        return f"{yr}Q3"
    if mmdd == "12-31":
        return f"{yr}年报"
    return d


def _compute_cn_seasonality(inc_rows: list[dict]) -> dict | None:
    """Compute average single-quarter revenue shares (Q1-Q4) from cumulative CN income statements."""
    rev_map: dict[str, float] = {}
    for r in inc_rows:
        d = r["_d"]
        v = _sf(r.get("TOTAL_OPERATE_INCOME")) or _sf(r.get("OPERATE_INCOME"))
        if v is not None and v > 0:
            rev_map[d] = v

    years = sorted({d[:4] for d in rev_map}, reverse=True)[:5]
    q_buckets: dict[int, list[float]] = {1: [], 2: [], 3: [], 4: []}
    latest_q_info = None

    for y in years:
        q1 = rev_map.get(f"{y}-03-31")
        h1 = rev_map.get(f"{y}-06-30")
        q3c = rev_map.get(f"{y}-09-30")
        fy = rev_map.get(f"{y}-12-31")
        if q1 is not None and h1 is not None and q3c is not None and fy is not None and fy > 0:
            sq = [q1, h1 - q1, q3c - h1, fy - q3c]
            if all(x >= 0 for x in sq):
                for idx, val in enumerate(sq, 1):
                    q_buckets[idx].append(val / fy * 100.0)

    if not q_buckets[1]:
        return None

    shares = [round(sum(q_buckets[i]) / len(q_buckets[i]), 1) for i in range(1, 5)]
    peak_q = shares.index(max(shares)) + 1
    trough_q = shares.index(min(shares)) + 1
    spread = round(max(shares) - min(shares), 1)

    # Check latest single-quarter YoY vs same quarter last year
    if years:
        ly = years[0]
        py = str(int(ly) - 1)
        for q_idx, d_cur, d_prev_cum, d_ly, d_ly_prev_cum in [
            (4, f"{ly}-12-31", f"{ly}-09-30", f"{py}-12-31", f"{py}-09-30"),
            (3, f"{ly}-09-30", f"{ly}-06-30", f"{py}-09-30", f"{py}-06-30"),
            (2, f"{ly}-06-30", f"{ly}-03-31", f"{py}-06-30", f"{py}-03-31"),
            (1, f"{ly}-03-31", None, f"{py}-03-31", None),
        ]:
            if d_cur in rev_map and d_ly in rev_map:
                if q_idx == 1:
                    c_sq, p_sq = rev_map[d_cur], rev_map[d_ly]
                elif d_prev_cum in rev_map and d_ly_prev_cum in rev_map:
                    c_sq = rev_map[d_cur] - rev_map[d_prev_cum]
                    p_sq = rev_map[d_ly] - rev_map[d_ly_prev_cum]
                else:
                    continue
                if p_sq > 0:
                    q_yoy = round((c_sq - p_sq) / p_sq * 100.0, 1)
                    tag = "旺季" if q_idx == peak_q else ("淡季" if q_idx == trough_q else "平季")
                    if q_idx == peak_q:
                        note = f"最新{ly}Q{q_idx}（传统旺季）单季营收同比 {q_yoy:+.1f}%：" + ("旺季更旺" if q_yoy >= 5 else ("旺季不旺，需留意需求" if q_yoy <= -5 else "旺季平稳"))
                    elif q_idx == trough_q:
                        note = f"最新{ly}Q{q_idx}（传统淡季）单季营收同比 {q_yoy:+.1f}%：" + ("淡季不淡，景气超预期" if q_yoy >= 8 else ("正常淡季波动" if q_yoy > -8 else "淡季承压"))
                    else:
                        note = f"最新{ly}Q{q_idx}（{tag}）单季营收同比 {q_yoy:+.1f}%"
                    latest_q_info = {"quarter": f"{ly}Q{q_idx}", "tag": tag, "yoy_pct": q_yoy, "note": note}
                    break

    season_strength = "明显淡旺季" if spread >= 12.0 else ("轻微波动" if spread >= 6.0 else "四季较均衡")
    return {
        "q_shares": shares,
        "peak_q": f"Q{peak_q}",
        "trough_q": f"Q{trough_q}",
        "spread_pct": spread,
        "years_used": len(q_buckets[1]),
        "strength": season_strength,
        "latest_note": latest_q_info["note"] if latest_q_info else f"基于近 {len(q_buckets[1])} 年完整年报统计，传统旺季 Q{peak_q}（{max(shares):.1f}%），淡季 Q{trough_q}（{min(shares):.1f}%）。",
        "latest_q": latest_q_info,
    }


def _fetch_cn_f10_quick(sym: str, name: str = "", timeout: int = 3) -> dict | None:
    """Best-effort on-demand EastMoney F10 fetch for uncached newly-added A-shares."""
    import urllib.request
    s = sym.strip().upper()
    prefix = "SH" if s.startswith("6") else ("SZ" if s.startswith(("0", "3")) else "BJ")
    em_code = f"{prefix}{s}"
    hdrs = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://emweb.securities.eastmoney.com/",
    }
    rec = {
        "market": "CN", "symbol": s, "name": name or s, "em_code": em_code,
        "actual_controller": "", "controller_ratio": None,
        "top_holder": "", "top_holder_ratio": None,
        "org_name": "", "em_industry": "", "csrc_industry": "",
        "main_business": "", "source": "eastmoney_f10_live",
    }
    try:
        req = urllib.request.Request(
            f"https://emweb.securities.eastmoney.com/PC_HSF10/ShareholderResearch/PageAjax?code={em_code}",
            headers=hdrs,
        )
        with urllib.request.urlopen(req, timeout=timeout) as r:
            sh = json.loads(r.read().decode("utf-8", "ignore"))
        sjkzr = sh.get("sjkzr") or []
        if isinstance(sjkzr, list) and sjkzr and isinstance(sjkzr[0], dict):
            rec["actual_controller"] = str(sjkzr[0].get("HOLDER_NAME") or "").strip()
            rec["controller_ratio"] = sjkzr[0].get("HOLD_RATIO")
        sdgd = sh.get("sdgd") or sh.get("sdltgd") or []
        if isinstance(sdgd, list) and sdgd and isinstance(sdgd[0], dict):
            rec["top_holder"] = str(sdgd[0].get("HOLDER_NAME") or "").strip()
            rec["top_holder_ratio"] = sdgd[0].get("HOLD_NUM_RATIO")
    except Exception:
        pass
    try:
        req = urllib.request.Request(
            f"https://emweb.securities.eastmoney.com/PC_HSF10/CompanySurvey/PageAjax?code={em_code}",
            headers=hdrs,
        )
        with urllib.request.urlopen(req, timeout=timeout) as r:
            sv = json.loads(r.read().decode("utf-8", "ignore"))
        jbzl = sv.get("jbzl") or []
        row = jbzl[0] if (isinstance(jbzl, list) and jbzl and isinstance(jbzl[0], dict)) else (jbzl if isinstance(jbzl, dict) else {})
        if row:
            rec["org_name"] = str(row.get("ORG_NAME") or "").strip()
            rec["em_industry"] = str(row.get("EM2016") or "").strip()
            rec["csrc_industry"] = str(row.get("INDUSTRYCSRC1") or "").strip()
            rec["main_business"] = str(row.get("MAIN_BUSINESS") or "").strip()
    except Exception:
        pass
    if rec["actual_controller"] or rec["em_industry"]:
        return rec
    return None


_CENTRAL_SOE_KEYS = (
    "国务院国有资产监督管理委员会", "国务院国资委", "国务院", "财政部",
    "中央汇金", "全国社会保障基金",
)
_CENTRAL_GROUP_KEYS = (
    "三峡集团", "长江三峡", "中国有研", "国家电网", "南方电网", "中国石油", "中国石化",
    "中国海油", "中国移动", "中国电信", "中国联通", "中国神华", "国家能源", "中国华能",
    "中国大唐", "中国华电", "国家电投", "中广核", "中国核电", "中船", "中国船舶",
    "中航", "航空工业", "中国中车", "中国铁建", "中国中铁", "中国交建", "中国建筑",
    "招商局", "中信", "华润", "中粮", "保利", "五矿", "中铝", "国药", "中国宝武",
)
_LOCAL_SOE_KEYS = (
    "国有资产监督管理委员会", "国资委", "人民政府", "财政厅", "财政局", "国有资产管理",
    "巨化集团", "省国资", "市国资",
)
_GLOBAL_TECH_L1 = {"NVDA", "03690", "01810", "BABA", "PDD", "TCOM", "600900"}
_KNOWN_L2_LEADERS = {"01024"}


def classify_company_profile(
    mkt: str,
    sym: str,
    root_dir: Path | None = None,
    name: str = "",
    business: str = "",
    sector_names: list[str] | None = None,
    mkt_cap_yi: float | None = None,
    ann_rev_yi: float | None = None,
    override_ctrl: dict | None = None,
) -> dict:
    """3-Layer Company Attribute Profile: T (Ownership/Credit) x M (Business Model) x L (Moat/Leader)."""
    m = str(mkt or "CN").upper()
    s = str(sym or "").strip().upper()
    key = f"{m}:{s}"
    parts = [str(name or ""), str(business or ""), " ".join(str(x) for x in (sector_names or []))]

    f10_rec: dict = {}
    cap_yi = _sf(mkt_cap_yi)
    display_name = str(name or s)

    if root_dir is not None:
        meta = root_dir / "meta"
        cache_p = meta / "company_profiles_cache.json"
        cp_doc = _safe_load_json(cache_p, {"by_key": {}})
        by_key = cp_doc.get("by_key") if isinstance(cp_doc, dict) else {}
        if isinstance(by_key, dict) and isinstance(by_key.get(key), dict):
            f10_rec = dict(by_key[key])
        elif m == "CN" and override_ctrl is None:
            live_rec = _fetch_cn_f10_quick(s, display_name)
            if live_rec:
                f10_rec = live_rec
                try:
                    if not isinstance(cp_doc, dict):
                        cp_doc = {"by_key": {}}
                    cp_doc.setdefault("by_key", {})[key] = live_rec
                    cp_doc["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    tmp_p = cache_p.with_suffix(".json.tmp")
                    tmp_p.write_text(json.dumps(cp_doc, ensure_ascii=False, indent=2), encoding="utf-8")
                    tmp_p.replace(cache_p)
                except Exception:
                    pass

        wl_doc = _safe_load_json(meta / "dashboard_watchlist.json", {"items": []})
        for wi in (wl_doc.get("items") or []):
            if str(wi.get("market") or "CN").upper() == m and str(wi.get("symbol") or "").upper() == s:
                display_name = str(wi.get("name") or display_name)
                parts.append(display_name)
                parts.append(str(wi.get("note") or ""))
                break

        wg_doc = _safe_load_json(meta / "watchlist_graph.json", {})
        ge = wg_doc.get(key) if isinstance(wg_doc, dict) else None
        if isinstance(ge, dict):
            parts.append(str(ge.get("name") or ""))
            parts.append(str(ge.get("business") or ""))
            dims = ge.get("dims") or {}
            parts.append(" ".join(str(x) for x in (dims.get("sector") or [])))

        if m == "CN":
            fd = _safe_load_json(meta / "fundamentals_latest.json", {})
            rec = (fd.get("by_code") or {}).get(s) if isinstance(fd, dict) else None
            if isinstance(rec, dict):
                parts.append(str(rec.get("name") or ""))
                parts.append(str(rec.get("industry") or ""))
                if cap_yi is None:
                    cap_yi = _sf(rec.get("mkt_cap_yi"))

    if isinstance(override_ctrl, dict):
        f10_rec = dict(override_ctrl)

    actual_ctrl = str(f10_rec.get("actual_controller") or "").strip()
    ctrl_ratio = _sf(f10_rec.get("controller_ratio"))
    top_holder = str(f10_rec.get("top_holder") or "").strip()
    top_ratio = _sf(f10_rec.get("top_holder_ratio"))
    em_ind = str(f10_rec.get("em_industry") or "").strip()
    main_biz = str(f10_rec.get("main_business") or "").strip()
    ctrl_src = str(f10_rec.get("source") or "rule_fallback")
    if em_ind:
        parts.append(em_ind)
    if main_biz:
        parts.append(main_biz[:160])

    blob = " ".join(parts)
    is_st = ("ST" in display_name.upper()) or ("*ST" in display_name.upper()) or ("退" in display_name and m == "CN")

    # -------- Layer 1: T (Ownership & Credit Tier) --------
    ctrl_blob = f"{actual_ctrl} {top_holder}"
    ownership_hint = str(f10_rec.get("ownership_hint") or "").upper()
    if ownership_hint in ("T1", "T2", "T3", "T4"):
        t_code = ownership_hint
    elif any(k in actual_ctrl for k in _CENTRAL_SOE_KEYS) or any(k in top_holder for k in _CENTRAL_GROUP_KEYS):
        t_code = "T1"
    elif any(k in ctrl_blob for k in _LOCAL_SOE_KEYS):
        t_code = "T2"
    elif is_st:
        t_code = "T4"
    elif (
        s in _GLOBAL_TECH_L1
        or (cap_yi is not None and cap_yi >= 100.0)
        or (ctrl_ratio is not None and ctrl_ratio >= 25.0 and (cap_yi is None or cap_yi >= 25.0))
        or (ann_rev_yi is not None and ann_rev_yi >= 30.0)
    ):
        t_code = "T3"
    else:
        t_code = "T4"

    t_label_map = {
        "T1": "央企/国资委直属",
        "T2": "地方国资平台",
        "T3": "成熟民企/大型平台",
        "T4": "中小民企/风险观察",
    }
    t_label = t_label_map[t_code]

    # -------- Layer 2: M (Business Model & Asset Attribute) --------
    model_hint = str(f10_rec.get("model_hint") or "").upper()
    if model_hint in ("M1", "M2", "M3", "M4", "M5", "M6", "M0"):
        m_code = model_hint
    elif (
        s == "600900"
        or "公用事业" in em_ind
        or any(k in blob for k in ("水电", "核电", "火电", "发电", "电力", "燃气", "高速", "港口", "铁路运输", "水务", "长江电力"))
    ):
        m_code = "M1"
    elif (
        s in ("NVDA",)
        or any(k in blob for k in ("半导体", "芯片", "算力", "人工智能", "AI算力", "靶材", "光刻", "电子化学", "GPU", "创新药", "生物医药", "军工", "软件开发", "英伟达", "有研"))
    ):
        m_code = "M2"
    elif (
        False
        or any(k in blob for k in ("铁路设备", "交运设备", "轨交", "高铁", "城轨", "汽车零部", "机械", "装备", "精密制造", "工业设备", "自动化设备"))
    ):
        m_code = "M3"
    elif any(k in blob for k in ("互联网", "外卖", "电商", "旅游", "酒店", "OTA", "出行", "消费电子", "短视频", "直播", "智能手机", "食品饮料", "零售", "美团", "拼多多", "阿里", "携程", "快手", "小米")):
        m_code = "M4"
    elif any(k in blob for k in ("基础化工", "化学制品", "化工", "硅烷", "有色", "稀土", "煤炭", "石油", "钢铁", "光伏", "锂电", "电池", "航运", "养殖", "锦华")):
        m_code = "M5"
    elif any(k in blob for k in ("银行", "保险", "证券", "券商", "多元金融")):
        m_code = "M6"
    else:
        m_code = "M0"

    m_meta = {
        "M1": {
            "code": "utility_infra",
            "short": "水电公用",
            "label": "水电/公用事业重资产红利型",
            "cycle_type": "红利弱周期（防御型）",
            "cycle_desc": "现金流稳健、高股息防御，弱市或退潮期常充当避风港，强市弹性相对温和。",
            "fin_focus": "经营现金流 / 自由现金流 / 低息长债覆息能力 / 分红稳定性",
        },
        "M2": {
            "code": "tech_growth",
            "short": "硬科技",
            "label": "硬科技/半导体/AI高研发成长型",
            "cycle_type": "科技成长强周期",
            "cycle_desc": "受外部关税/芯片管制、产业资本开支与风险偏好影响大，波动显著高于大盘。",
            "fin_focus": "利润纸面水分 / 真实主业PE泡沫 / 研发绝对投入 / 存货周转",
        },
        "M3": {
            "code": "mfg_order",
            "short": "订单制造",
            "label": "高端制造/订单驱动配套型",
            "cycle_type": "顺周期制造 / 订单驱动",
            "cycle_desc": "依赖财政投资、设备更新与招标周期，通常滞后宏观拐点但业绩可验证。",
            "fin_focus": "卖货收现比 / 存货与营收增速差 / 大客户应收账款回款",
        },
        "M4": {
            "code": "platform_consumer",
            "short": "平台消费",
            "label": "互联网平台/消费出行型",
            "cycle_type": "消费 / 互联网平台周期",
            "cycle_desc": "受居民消费意愿、补贴竞争格局与假期旺季节奏影响。",
            "fin_focus": "自由现金流 / 在手现金安全垫 / 利润含金量与份额竞争",
        },
        "M5": {
            "code": "cyclical_resource",
            "short": "强周期化工",
            "label": "强周期资源/化工/新能源材料型",
            "cycle_type": "强周期价格驱动",
            "cycle_desc": "受供需错配与大宗价格波动驱动，谨防景气顶点低PE陷阱。",
            "fin_focus": "库存强度 / 资本开支与自由现金流 / 产品价格周期位置",
        },
        "M6": {
            "code": "financial",
            "short": "金融类",
            "label": "金融/类金融重资本型",
            "cycle_type": "利率与信用周期",
            "cycle_desc": "受净息差、资本市场成交与信用风险影响大，不能套用制造业净现比口径。",
            "fin_focus": "核心资本充足 / 资产质量 / 分红率与估值分位",
        },
        "M0": {
            "code": "general",
            "short": "综合常规",
            "label": "综合/常规商业模式",
            "cycle_type": "混合周期（常规跟踪）",
            "cycle_desc": "结合公司自身营收淡旺季与行业景气度跟踪。",
            "fin_focus": "扣非含金量 / 净现比 / 收现比 / 负债安全垫",
        },
    }[m_code]

    # -------- Layer 3: L (Industry Leader & Moat Tier) --------
    leader_hint = str(f10_rec.get("leader_hint") or "").upper()
    if leader_hint in ("L1", "L2", "L3"):
        l_code = leader_hint
        l_reason = "全球/国内行业地位核心档案判定"
    elif s in _GLOBAL_TECH_L1 or (cap_yi is not None and cap_yi >= 1000.0):
        l_code = "L1"
        l_reason = f"特许垄断或千亿级龙头体量（市值 {cap_yi:.0f}亿）" if cap_yi is not None else "行业绝对寡头/核心平台"
    elif t_code in ("T1", "T2") and not is_st:
        l_code = "L2"
        l_reason = "央地国资核心上市平台，细分领域资源壁垒稳固"
    elif s in _KNOWN_L2_LEADERS or (cap_yi is not None and cap_yi >= 80.0 and not is_st) or (t_code == "T3" and not is_st):
        l_code = "L2"
        l_reason = f"细分赛道头部/成熟民企（市值 {cap_yi:.0f}亿）" if cap_yi is not None else "细分领域核心竞争地位"
    else:
        l_code = "L3"
        l_reason = "中小体量或红海竞争尾部，抗周期与议价能力偏弱"

    l_label_map = {
        "L1": "行业寡头/霸主",
        "L2": "细分核心/隐形冠军",
        "L3": "红海跟风/尾部",
    }
    l_label = l_label_map[l_code]

    # -------- Blue-Team differentiated calibration note --------
    if t_code in ("T1", "T2") and m_code == "M1":
        blue_note = f"{t_code}×M1 专属豁免：允许低息长债现金流穿透（25%–65%负债率且净现比≥80%、利率≤4%或覆息≥4x免判红雷）。"
    elif t_code in ("T1", "T2") and m_code == "M2":
        blue_note = f"{t_code}×M2 严格口径：央地国资背景仅降信用/退市担忧，不豁免净现比、纸面利润与高估值泡沫。"
    elif t_code == "T4":
        blue_note = "T4 最严风控：任意 1 项红雷或重大利空公告直接触发一票否决拉黑，常态单股仓位硬上限 ≤5%。"
    elif m_code == "M3":
        blue_note = "M3 订单制造口径：高库存配 ≥95% 收现比属积极备货可化解；应收高但回款稳时标为大客户账期常态。"
    elif m_code == "M5":
        blue_note = "M5 强周期口径：重点防范景气顶点低PE陷阱、扩产高峰与库存积压同步导致现金流转负。"
    else:
        blue_note = "执行标准蓝军财务排雷阈值，同步核查减持、质押与商誉/应收暗哨。"

    tier_tag = f"{t_code}×{m_code}×{l_code}"
    return {
        "code": m_meta["code"],
        "label": m_meta["label"],
        "cycle_type": m_meta["cycle_type"],
        "cycle_desc": m_meta["cycle_desc"],
        "fin_focus": m_meta["fin_focus"],
        "blue_rule_note": blue_note,
        "tier_tag": tier_tag,
        "ownership_tier": t_code,
        "ownership_label": t_label,
        "actual_controller": actual_ctrl or ("未披露/规则兜底" if m == "CN" else "境外公众/机构治理"),
        "controller_ratio": ctrl_ratio,
        "top_holder": top_holder,
        "top_holder_ratio": top_ratio,
        "controller_source": ctrl_src,
        "em_industry": em_ind,
        "model_code": m_code,
        "model_short": m_meta["short"],
        "model_label": m_meta["label"],
        "leader_tier": l_code,
        "leader_label": l_label,
        "leader_reason": l_reason,
    }

def _evaluate_red_flags(
    mkt: str,
    report_label: str,
    ann_fac: float,
    rev: float | None,
    rev_prev: float | None,
    np_parent: float | None,
    np_deduct: float | None,
    invest_inc: float | None,
    fair_val: float | None,
    ocf: float | None,
    sales_cash: float | None,
    capex: float | None,
    rd_exp: float | None,
    cash: float | None,
    inventory: float | None,
    inv_prev: float | None,
    receiv: float | None,
    total_assets: float | None,
    total_liab: float | None,
    ib_debt: float | None,
    interest_exp: float | None,
    np_prev: float | None = None,
    company_profile: dict | None = None,
    ttm_net_cash_ratio: float | None = None,
    is_annual: bool = False,
) -> tuple[list[dict], dict]:
    flags: list[dict] = []

    # Derived core ratios
    deduct_ratio = round(np_deduct / np_parent * 100.0, 1) if (np_deduct is not None and np_parent and np_parent > 0) else None
    paper_sum = (invest_inc or 0.0) + (fair_val or 0.0)
    paper_ratio = round(paper_sum / np_parent * 100.0, 1) if ((invest_inc is not None or fair_val is not None) and np_parent and np_parent > 0) else None
    net_cash_ratio = round(ocf / np_parent * 100.0, 1) if (ocf is not None and np_parent is not None and np_parent > 0) else None
    sales_cash_ratio = round(sales_cash / rev * 100.0, 1) if (sales_cash is not None and rev and rev > 0) else None
    inv_asset_pct = round(inventory / total_assets * 100.0, 1) if (inventory is not None and total_assets and total_assets > 0) else None
    rec_asset_pct = round(receiv / total_assets * 100.0, 1) if (receiv is not None and total_assets and total_assets > 0) else None
    rev_yoy = round((rev - rev_prev) / abs(rev_prev) * 100.0, 1) if (rev is not None and rev_prev and rev_prev > 0) else None
    inv_yoy = round((inventory - inv_prev) / abs(inv_prev) * 100.0, 1) if (inventory is not None and inv_prev and inv_prev > 0) else None
    debt_asset_pct = round(ib_debt / total_assets * 100.0, 1) if (ib_debt is not None and total_assets and total_assets > 0) else None
    liab_ratio_pct = round(total_liab / total_assets * 100.0, 1) if (total_liab is not None and total_assets and total_assets > 0) else None
    cash_cover = round(cash / ib_debt, 2) if (cash is not None and ib_debt and ib_debt > 0) else None
    implied_rate = round(abs(interest_exp) * ann_fac / ib_debt * 100.0, 2) if (interest_exp is not None and ib_debt and ib_debt > 0) else None
    fcf = (ocf - abs(capex)) if (ocf is not None and capex is not None) else None
    rd_pct = round(abs(rd_exp) / rev * 100.0, 1) if (rd_exp is not None and rev and rev > 0) else None
    rd_yi = _yi(abs(rd_exp)) if rd_exp is not None else None
    ann_rev_yi = round(_yi(rev) * ann_fac, 2) if (rev is not None and rev > 0 and _yi(rev) is not None) else None
    net_margin = round(np_parent / rev * 100.0, 1) if (np_parent is not None and rev and rev > 0) else None
    np_yoy = round((np_parent - np_prev) / abs(np_prev) * 100.0, 1) if (np_parent is not None and np_prev is not None and np_prev > 0) else None
    if np_parent is not None and (invest_inc is not None or fair_val is not None) and paper_sum > 0:
        core_np = np_parent - paper_sum
    elif np_deduct is not None:
        core_np = np_deduct
    else:
        core_np = np_parent

    # 1. Profit Quality (Paper / Non-recurring check — 科创半导体ETF讲座核心)
    if np_parent is not None and np_parent <= 0:
        flags.append({
            "name": "主业盈利状态",
            "grade": "C",
            "status": "黄警",
            "value": f"亏损 {_yi(abs(np_parent))}亿",
            "detail": f"{report_label}处于亏损阶段，需重点关注营收能否持续放量突破以及在手现金消耗速度。",
        })
    elif paper_ratio is not None and paper_ratio >= 35:
        flags.append({
            "name": "利润含金量（金融/投资收益）",
            "grade": "D",
            "status": "红雷",
            "value": f"水分约 {paper_ratio}%",
            "detail": f"投资收益+公允价值变动合计 {_yi(paper_sum)}亿，占归母净利润比例偏高，警惕“纸面富贵”。",
        })
    elif deduct_ratio is not None and deduct_ratio < 70:
        flags.append({
            "name": "利润含金量（扣非占比）",
            "grade": "C",
            "status": "黄警",
            "value": f"扣非占 {deduct_ratio}%",
            "detail": "主业扣非利润占比不足 70%，利润中非经常性损益（补贴/投资等）占比较高。",
        })
    elif deduct_ratio is not None:
        flags.append({
            "name": "利润含金量（主业扎实度）",
            "grade": "A",
            "status": "健康",
            "value": f"扣非占 {deduct_ratio}%",
            "detail": "利润主要来自主营业务，金融/纸面收益占比可控，含金量较扎实。",
        })
    elif paper_ratio is not None:
        flags.append({
            "name": "利润含金量（纸面收益占比）",
            "grade": "A" if paper_ratio < 15 else "B",
            "status": "健康",
            "value": f"非主业占 {paper_ratio}%",
            "detail": "投资与公允价值变动占比不高，利润结构相对清晰。",
        })

    # 1b. Single-bar profit spike alarm (安集科技 / 中船特气“一根柱子暴涨”警报)
    if np_yoy is not None and np_yoy >= 150.0 and np_parent is not None and np_parent > 0:
        spike_reasons = []
        if paper_ratio is not None and paper_ratio >= 30.0:
            spike_reasons.append(f"非主业/金融收益占 {paper_ratio}%（疑似外力/开外挂）")
        if net_cash_ratio is not None and net_cash_ratio < 40.0:
            spike_reasons.append(f"净现比仅 {net_cash_ratio}%（利润没收回现金）")
        if spike_reasons:
            flags.append({
                "name": "利润暴涨存疑（一根柱子警报）",
                "grade": "D",
                "status": "红雷",
                "value": f"净利同比 +{np_yoy:.0f}%",
                "detail": f"归母净利单期暴增 +{np_yoy:.0f}%，但{'且'.join(spike_reasons)}，属典型“一根柱子”异动，看不明白宁可先避开。",
            })

    # 2. Net Cash Ratio (严格执行摩尔线程讲座原则：亏损企业直接忽略净现比负值！)
    if np_parent is not None and np_parent <= 0:
        flags.append({
            "name": "净现比（现金流匹配）",
            "grade": "B",
            "status": "可化解",
            "value": "亏损不适用",
            "detail": "企业当前处于亏损期，净现比负数没有参考意义（避免误伤），已改为核查在手现金与有息负债覆盖。",
        })
    elif net_cash_ratio is not None:
        if net_cash_ratio < 40:
            paper_bad = (paper_ratio is not None and paper_ratio >= 25.0)
            if is_annual:
                flags.append({
                    "name": "净现比（经营现金流÷净利）",
                    "grade": "D",
                    "status": "红雷",
                    "value": f"年报 {net_cash_ratio}%",
                    "detail": f"完整年报归母净利 {_yi(np_parent)}亿，经营现金流仅 {_yi(ocf)}亿，全年利润没怎么收回现金。",
                })
            elif (ttm_net_cash_ratio is not None and ttm_net_cash_ratio < 40.0) or (net_cash_ratio < 0 and paper_bad):
                ttm_txt = f" · 滚动全年 {ttm_net_cash_ratio}%" if ttm_net_cash_ratio is not None else ""
                flags.append({
                    "name": "净现比（季报+滚动全年）",
                    "grade": "D",
                    "status": "红雷",
                    "value": f"{net_cash_ratio}%{ttm_txt}",
                    "detail": f"不仅单期净现比偏低（归母净利 {_yi(np_parent)}亿 / 经营现金流 {_yi(ocf)}亿），滚动全年或利润含金量同步恶化，属于真失血红雷。",
                })
            elif ttm_net_cash_ratio is not None and ttm_net_cash_ratio >= 60.0:
                flags.append({
                    "name": "净现比（单季季节性豁免）",
                    "grade": "B",
                    "status": "可化解",
                    "value": f"单期 {net_cash_ratio}% · 全年 {ttm_net_cash_ratio}%",
                    "detail": "18年回测显示单季净现比易受回款淡旺季误伤；该股滚动全年净现比健康，降为季节性波动（不拉黑）。",
                })
            else:
                ttm_txt = f" · 滚动全年 {ttm_net_cash_ratio}%" if ttm_net_cash_ratio is not None else " · 暂缺滚动全年"
                flags.append({
                    "name": "净现比（单季待全年复核）",
                    "grade": "C",
                    "status": "黄警",
                    "value": f"单期 {net_cash_ratio}%{ttm_txt}",
                    "detail": "单期现金回流偏慢，但按 18 年回测不直接一刀切拉黑，降为黄警观察，等下一份年报/滚动全年复核。",
                })
        elif net_cash_ratio < 80:
            flags.append({
                "name": "净现比（经营现金流÷净利）",
                "grade": "C",
                "status": "黄警",
                "value": f"{net_cash_ratio}%",
                "detail": "现金回流略慢于账面利润，需结合应收账款和备货节奏继续跟踪。",
            })
        else:
            flags.append({
                "name": "净现比（经营现金流÷净利）",
                "grade": "A",
                "status": "健康",
                "value": f"{net_cash_ratio}%",
                "detail": f"经营现金流 {_yi(ocf)}亿，与账面利润匹配较好，造血能力扎实。",
            })

    # 3. Sales Cash Ratio (CN only)
    if sales_cash_ratio is not None:
        if sales_cash_ratio < 80:
            flags.append({
                "name": "收现比（卖货回款率）",
                "grade": "C",
                "status": "黄警",
                "value": f"{sales_cash_ratio}%",
                "detail": "销售商品收到的现金明显低于营收，存在赊销或票据占压资金现象。",
            })
        else:
            flags.append({
                "name": "收现比（卖货回款率）",
                "grade": "A",
                "status": "健康",
                "value": f"{sales_cash_ratio}%",
                "detail": "卖货回款顺畅，下游客户付款质量良好。",
            })

    # 4. Inventory Intensity (华海清科讲座核心：存货占总资产 + 备货合理性)
    if inv_asset_pct is not None and inv_asset_pct > 2:
        if inv_asset_pct >= 28:
            if sales_cash_ratio is not None and sales_cash_ratio >= 95.0:
                flags.append({
                    "name": "库存强度与回款穿透",
                    "grade": "B",
                    "status": "可化解",
                    "value": f"库存 {inv_asset_pct}% · 收现比 {sales_cash_ratio}%",
                    "detail": f"存货占总资产达 {inv_asset_pct}% 偏高，但卖货收现比高达 {sales_cash_ratio}%，说明备货大概率对应真实订单且回款顺畅，属有理有据的积极备货（仍需跟踪后续消化速度）。",
                })
            elif inv_yoy is not None and rev_yoy is not None and inv_yoy > rev_yoy + 15:
                flags.append({
                    "name": "库存强度（存货÷总资产）",
                    "grade": "D",
                    "status": "红雷",
                    "value": f"{inv_asset_pct}%",
                    "detail": f"存货占总资产偏高且存货同比（{inv_yoy:+.1f}%）远快于营收（{rev_yoy:+.1f}%），警惕积压减值。",
                })
            else:
                flags.append({
                    "name": "库存强度（存货÷总资产）",
                    "grade": "C",
                    "status": "黄警",
                    "value": f"{inv_asset_pct}%",
                    "detail": "存货占总资产比例偏高，需结合订单和后续消化速度判断是积极备货还是压库。",
                })
        elif inv_asset_pct >= 18:
            flags.append({
                "name": "库存强度（存货÷总资产）",
                "grade": "B",
                "status": "健康",
                "value": f"{inv_asset_pct}%",
                "detail": "存货占比处于制造业常见中位水平，整体可控。",
            })

    # 5. Interest-Bearing Debt & Implied Rate Penetration (摩尔线程 + 公用事业重资产属性豁免)
    profile_code = str((company_profile or {}).get("code") or "general")
    own_tier = str((company_profile or {}).get("ownership_tier") or "T3")
    ocf_int_cover = round(ocf / abs(interest_exp), 2) if (ocf is not None and ocf > 0 and interest_exp is not None and abs(interest_exp) > 0) else None
    if debt_asset_pct is not None:
        if debt_asset_pct >= 25:
            if (
                profile_code == "utility_infra"
                and own_tier in ("T1", "T2")
                and debt_asset_pct < 65
                and net_cash_ratio is not None and net_cash_ratio >= 80
                and ocf is not None and ocf > 0
                and ((implied_rate is not None and implied_rate <= 4.0) or (ocf_int_cover is not None and ocf_int_cover >= 4.0))
            ):
                rate_txt = f" · 利率 {implied_rate}%" if implied_rate is not None else ""
                cov_txt = f"经营现金流覆盖利息 {ocf_int_cover}x，" if ocf_int_cover is not None else ""
                flags.append({
                    "name": "重资产公用事业低息债（现金流覆盖充足）",
                    "grade": "B",
                    "status": "可化解",
                    "value": f"负债率 {debt_asset_pct}%{rate_txt}",
                    "detail": f"水电/公用事业属于典型重资产长期低息债模式，当前净现比 {net_cash_ratio}%、{cov_txt}经营现金流 {_yi(ocf)}亿、自由现金流 {_yi(fcf)}亿，造血覆盖充足，不按普通制造红雷误杀。",
                })
            elif (implied_rate is not None and implied_rate <= 3.0) and (cash_cover is not None and cash_cover >= 0.8):
                flags.append({
                    "name": "有息负债与隐含利率穿透",
                    "grade": "B",
                    "status": "可化解",
                    "value": f"负债率 {debt_asset_pct}% · 利率 {implied_rate}%",
                    "detail": f"表面有息负债率偏高，但穿透隐含贷款利率仅约 {implied_rate}% 且现金覆盖有息负债 {cash_cover}x（类似低息专款+理财对冲），利息负担轻。",
                })
            elif cash_cover is not None and cash_cover >= 1.5:
                flags.append({
                    "name": "有息负债与现金覆盖",
                    "grade": "B",
                    "status": "可化解",
                    "value": f"负债率 {debt_asset_pct}% · 覆盖 {cash_cover}x",
                    "detail": "虽有一定有息借款，但在手现金充足可完全覆盖债务，短期偿债压力小。",
                })
            else:
                flags.append({
                    "name": "有息负债与偿债风险",
                    "grade": "D",
                    "status": "红雷",
                    "value": f"负债率 {debt_asset_pct}%",
                    "detail": f"有息负债占总资产达 {debt_asset_pct}%{f'，现金覆盖仅 {cash_cover}x' if cash_cover is not None else ''}{f'，估算利率 {implied_rate}%' if implied_rate is not None else ''}，关注财务费用侵蚀。",
                })
        elif debt_asset_pct <= 12:
            flags.append({
                "name": "有息负债安全垫",
                "grade": "A",
                "status": "健康",
                "value": f"仅 {debt_asset_pct}%",
                "detail": "有息负债率很低，几乎不受高利率环境拖累。",
            })

    # 6. R&D Efficiency (芯源微 + 华峰测控小体量基数防误伤)
    if rd_pct is not None and rd_pct >= 12:
        is_small_base = (
            ann_rev_yi is not None
            and ((mkt in ("CN", "HK") and ann_rev_yi < 15.0) or (mkt == "US" and ann_rev_yi < 2.0))
        )
        if np_parent is not None and (np_parent <= 0 or (net_margin is not None and net_margin < 5)):
            if is_small_base:
                flags.append({
                    "name": "研发投入（小体量基数效应）",
                    "grade": "B",
                    "status": "可化解",
                    "value": f"研发占营收 {rd_pct}%（绝对额 {rd_yi}亿）",
                    "detail": f"研发费用率偏高，但年化营收仅约 {ann_rev_yi}亿、绝对投入 {rd_yi}亿，属小体量基数效应，看绝对投入负担而非单看比例。",
                })
            else:
                flags.append({
                    "name": "研发投入转化效率",
                    "grade": "C",
                    "status": "黄警",
                    "value": f"研发占营收 {rd_pct}%（{rd_yi}亿）",
                    "detail": f"高强度研发投入（当期绝对投入约 {rd_yi}亿）暂未有效转化为丰厚净利润，需持续观察新品放量进度。",
                })
        else:
            small_note = f"（年化营收约 {ann_rev_yi}亿，存在小体量基数效应）" if is_small_base else ""
            flags.append({
                "name": "研发投入与护城河",
                "grade": "A",
                "status": "健康",
                "value": f"研发占营收 {rd_pct}%（{rd_yi}亿）",
                "detail": f"高研发投入同时保持盈利，技术护城河较稳。{small_note}",
            })

    # 7. Free Cash Flow / CapEx pressure
    if fcf is not None and fcf < 0 and ocf is not None and ocf > 0:
        flags.append({
            "name": "资本开支与自由现金流",
            "grade": "C",
            "status": "黄警",
            "value": f"自由现金 {_yi(fcf)}亿",
            "detail": f"经营现金流虽为正（{_yi(ocf)}亿），但购建资产/扩产支出较大（{_yi(abs(capex))}亿），短期自由现金流承压。",
        })

    kv = {
        "rev_yi": _yi(rev),
        "rev_yoy": rev_yoy,
        "np_parent_yi": _yi(np_parent),
        "np_deduct_yi": _yi(np_deduct),
        "deduct_ratio": deduct_ratio,
        "paper_sum_yi": _yi(paper_sum) if (invest_inc is not None or fair_val is not None) else None,
        "paper_ratio": paper_ratio,
        "ocf_yi": _yi(ocf),
        "net_cash_ratio": net_cash_ratio,
        "ttm_net_cash_ratio": ttm_net_cash_ratio,
        "sales_cash_ratio": sales_cash_ratio,
        "capex_yi": _yi(abs(capex)) if capex is not None else None,
        "fcf_yi": _yi(fcf),
        "rd_pct": rd_pct,
        "net_margin": net_margin,
        "cash_yi": _yi(cash),
        "inventory_yi": _yi(inventory),
        "inv_asset_pct": inv_asset_pct,
        "inv_yoy": inv_yoy,
        "receiv_yi": _yi(receiv),
        "rec_asset_pct": rec_asset_pct,
        "total_assets_yi": _yi(total_assets),
        "liab_ratio_pct": liab_ratio_pct,
        "ib_debt_yi": _yi(ib_debt),
        "debt_asset_pct": debt_asset_pct,
        "cash_cover": cash_cover,
        "implied_rate_pct": implied_rate,
        "np_yoy": np_yoy,
        "core_np_yi": _yi(core_np),
        "rd_yi": rd_yi,
    }
    return flags, kv


def _build_valuation_ruler(
    mkt: str,
    mkt_cap_yi: float | None,
    rev_yi: float | None,
    report_date: str,
    net_margin: float | None,
    np_parent_yi: float | None = None,
    core_np_yi: float | None = None,
    paper_ratio: float | None = None,
) -> tuple[str, float | None]:
    if not mkt_cap_yi or mkt_cap_yi <= 0:
        return "", None
    fac = _ann_factor(report_date)
    ann_rev = round(rev_yi * fac, 1) if (rev_yi and rev_yi > 0) else None
    if not ann_rev:
        return "", None
    target_margin = 20.0 if (net_margin is None or net_margin <= 5) else min(35.0, max(10.0, round(net_margin, 0)))
    req_rev_30x = round(mkt_cap_yi / 30.0 / (target_margin / 100.0), 1)
    req_rev_50x = round(mkt_cap_yi / 50.0 / (target_margin / 100.0), 1)
    unit = "亿" if mkt == "CN" else ("亿港元" if mkt == "HK" else "亿美元")
    ruler = f"终局标尺：按 {target_margin:.0f}% 稳态净利率估算，撑起当前约 {mkt_cap_yi:.0f}{unit} 市值，30倍PE需年营收约 {req_rev_30x:.0f}{unit}（50倍约 {req_rev_50x:.0f}{unit}）；当前年化营收约 {ann_rev:.0f}{unit}。"

    core_pe: float | None = None
    if core_np_yi is not None:
        ann_core = round(core_np_yi * fac, 2)
        ann_np = round(np_parent_yi * fac, 2) if np_parent_yi is not None else None
        headline_pe = round(mkt_cap_yi / ann_np, 1) if (ann_np is not None and ann_np > 0) else None
        if ann_core > 0:
            core_pe = round(mkt_cap_yi / ann_core, 1)
        if paper_ratio is not None and paper_ratio >= 20.0:
            if ann_core <= 0:
                ruler += f" ｜ ⚠️ 剔除投资/公允价值收益后主业实际亏损（约 {ann_core:.2f}{unit}），账面PE已失真！"
            else:
                bubble_note = "，警惕纸面利润泡沫" if (core_pe >= 50.0 or (headline_pe is not None and core_pe >= headline_pe * 1.4)) else ""
                hl_txt = f"{headline_pe:.1f}倍" if headline_pe is not None else "—"
                ruler += f" ｜ 真实主业标尺：剔除金融/投资收益后年化主业净利约 {ann_core:.1f}{unit}，真实主业PE约 {core_pe:.1f}倍（账面PE约 {hl_txt}{bubble_note}）。"
        elif core_pe is not None and core_pe >= 60.0:
            ruler += f" ｜ 当前年化主业PE约 {core_pe:.1f}倍，估值明显偏贵，短期缺乏安全边际。"

    return ruler, core_pe


def compute_financial_diagnosis(
    mkt: str,
    sym: str,
    root_dir: Path,
    cur_close: float | None = None,
    mkt_cap_yi: float | None = None,
) -> dict:
    m = str(mkt or "CN").upper()
    s = str(sym or "").strip().upper()
    profile = classify_company_profile(m, s, root_dir=root_dir, mkt_cap_yi=mkt_cap_yi)
    fdir = root_dir / "company" / "financials" / m / s
    cache_key = f"{m}:{s}:{profile.get('tier_tag') or profile['code']}:{round(mkt_cap_yi or 0, 1)}:cal18y"

    # Cache by directory mtime of income.csv
    inc_p = fdir / "income.csv"
    if not inc_p.exists():
        return {"ok": False, "reason": "暂无本地三张财报 CSV"}
    mtime = inc_p.stat().st_mtime
    cached = _FIN_CACHE.get(cache_key)
    if cached and cached[0] == mtime:
        return cached[1]

    bal_p = fdir / "balance.csv"
    cf_p = fdir / "cashflow.csv"
    periods: list[dict] = []
    seasonality = None
    flags: list[dict] = []
    kv: dict = {}
    currency_unit = "元"
    report_date = ""
    report_label = ""

    try:
        if m == "CN":
            inc_rows = _load_cn_csv_by_date(inc_p)
            bal_map = {r["_d"]: r for r in _load_cn_csv_by_date(bal_p)}
            cf_map = {r["_d"]: r for r in _load_cn_csv_by_date(cf_p)}
            if not inc_rows:
                return {"ok": False, "reason": "财报为空"}
            seasonality = _compute_cn_seasonality(inc_rows)
            r0 = inc_rows[0]
            report_date = r0["_d"]
            report_label = r0.get("REPORT_DATE_NAME") or _fmt_report_label(report_date)
            prev_same_d = f"{int(report_date[:4]) - 1}{report_date[4:]}"
            inc_prev = next((r for r in inc_rows if r["_d"] == prev_same_d), None)
            b0 = bal_map.get(report_date) or {}
            bp = bal_map.get(prev_same_d) or {}
            c0 = cf_map.get(report_date) or {}

            rev = _pick(r0, ["TOTAL_OPERATE_INCOME", "OPERATE_INCOME"])
            rev_prev = _pick(inc_prev, ["TOTAL_OPERATE_INCOME", "OPERATE_INCOME"]) if inc_prev else None
            np_parent = _pick(r0, ["PARENT_NETPROFIT", "NETPROFIT"])
            np_prev = _pick(inc_prev, ["PARENT_NETPROFIT", "NETPROFIT"]) if inc_prev else None
            np_deduct = _pick(r0, ["DEDUCT_PARENT_NETPROFIT"])
            invest_inc = _pick(r0, ["INVEST_INCOME"])
            fair_val = _pick(r0, ["FAIRVALUE_CHANGE_INCOME"])
            interest_exp = _pick(r0, ["FE_INTEREST_EXPENSE"])
            rd_exp = _pick(r0, ["RESEARCH_EXPENSE"])
            ocf = _pick(c0, ["NETCASH_OPERATE"])
            sales_cash = _pick(c0, ["SALES_SERVICES"])
            capex = _pick(c0, ["CONSTRUCT_LONG_ASSET"])
            cash = _pick(b0, ["MONETARYFUNDS"])
            inventory = _pick(b0, ["INVENTORY"])
            inv_prev = _pick(bp, ["INVENTORY"])
            receiv = _pick(b0, ["ACCOUNTS_RECE", "NOTE_ACCOUNTS_RECE"])
            total_assets = _pick(b0, ["TOTAL_ASSETS"])
            total_liab = _pick(b0, ["TOTAL_LIABILITIES"])
            debt_parts = [_pick(b0, [k]) or 0.0 for k in ("SHORT_LOAN", "NONCURRENT_LIAB_1YEAR", "LONG_LOAN", "BOND_PAYABLE")]
            ib_debt = sum(debt_parts) if any(x > 0 for x in debt_parts) else (0.0 if total_assets else None)

            is_annual_cn = str(report_date).endswith("-12-31")
            ttm_ncr = None
            if (not is_annual_cn) and inc_prev is not None:
                prev_fy_d = f"{int(report_date[:4]) - 1}-12-31"
                inc_fy = next((r for r in inc_rows if r["_d"] == prev_fy_d), None)
                cf_fy = cf_map.get(prev_fy_d) or {}
                cf_prev_same = cf_map.get(prev_same_d) or {}
                np_fy = _pick(inc_fy, ["PARENT_NETPROFIT", "NETPROFIT"]) if inc_fy else None
                ocf_fy = _pick(cf_fy, ["NETCASH_OPERATE"]) if cf_fy else None
                ocf_ps = _pick(cf_prev_same, ["NETCASH_OPERATE"]) if cf_prev_same else None
                if None not in (ocf, ocf_fy, ocf_ps, np_parent, np_fy, np_prev):
                    np_ttm = np_parent + np_fy - np_prev
                    ocf_ttm = ocf + ocf_fy - ocf_ps
                    if np_ttm > 0:
                        ttm_ncr = round(ocf_ttm / np_ttm * 100.0, 1)
            flags, kv = _evaluate_red_flags(
                m, report_label, _ann_factor(report_date),
                rev, rev_prev, np_parent, np_deduct, invest_inc, fair_val,
                ocf, sales_cash, capex, rd_exp, cash, inventory, inv_prev, receiv,
                total_assets, total_liab, ib_debt, interest_exp, np_prev=np_prev,
                company_profile=profile, ttm_net_cash_ratio=ttm_ncr, is_annual=is_annual_cn,
            )
            for r in inc_rows[:6]:
                d = r["_d"]
                rv = _pick(r, ["TOTAL_OPERATE_INCOME", "OPERATE_INCOME"])
                npv = _pick(r, ["PARENT_NETPROFIT", "NETPROFIT"])
                oc = _pick(cf_map.get(d) or {}, ["NETCASH_OPERATE"])
                ncr = round(oc / npv * 100.0, 1) if (oc is not None and npv is not None and npv > 0) else None
                periods.append({
                    "label": r.get("REPORT_DATE_NAME") or _fmt_report_label(d),
                    "date": d,
                    "rev_yi": _yi(rv),
                    "np_yi": _yi(npv),
                    "ocf_yi": _yi(oc),
                    "net_cash_ratio": ncr,
                })

        elif m == "HK":
            currency_unit = "港元/人民币"
            inc_m = _load_long_csv_by_date(inc_p, "STD_ITEM_NAME")
            bal_m = _load_long_csv_by_date(bal_p, "STD_ITEM_NAME")
            cf_m = _load_long_csv_by_date(cf_p, "STD_ITEM_NAME")
            dates = sorted(inc_m.keys(), reverse=True)
            if not dates:
                return {"ok": False, "reason": "港股财报为空"}
            report_date = dates[0]
            report_label = _fmt_report_label(report_date)
            prev_d = f"{int(report_date[:4]) - 1}{report_date[4:]}"
            r0, rp = inc_m[report_date], inc_m.get(prev_d) or {}
            b0, bp = bal_m.get(report_date) or {}, bal_m.get(prev_d) or {}
            c0 = cf_m.get(report_date) or {}

            rev = _pick(r0, ["营业额", "营运收入"])
            rev_prev = _pick(rp, ["营业额", "营运收入"])
            np_parent = _pick(r0, ["股东应占溢利", "除税后溢利", "持续经营业务税后利润"])
            np_prev = _pick(rp, ["股东应占溢利", "除税后溢利", "持续经营业务税后利润"])
            fair_val = _pick(r0, ["重估盈余"])
            interest_exp = _pick(r0, ["融资成本"])
            rd_exp = _pick(r0, ["研发费用"])
            ocf = _pick(c0, ["经营业务现金净额", "经营产生现金"])
            capex = _pick(c0, ["购建固定资产"])
            cash = _pick(b0, ["现金及等价物"])
            inventory = _pick(b0, ["存货"])
            inv_prev = _pick(bp, ["存货"])
            receiv = _pick(b0, ["应收帐款"])
            total_assets = _pick(b0, ["总资产"])
            total_liab = _pick(b0, ["总负债"])
            debt_parts = [_pick(b0, [k]) or 0.0 for k in ("短期贷款", "长期贷款", "应付票据(非流动)")]
            ib_debt = sum(debt_parts) if any(x > 0 for x in debt_parts) else (0.0 if total_assets else None)

            flags, kv = _evaluate_red_flags(
                m, report_label, _ann_factor(report_date),
                rev, rev_prev, np_parent, None, None, fair_val,
                ocf, None, capex, rd_exp, cash, inventory, inv_prev, receiv,
                total_assets, total_liab, ib_debt, interest_exp, np_prev=np_prev, company_profile=profile,
            )
            for d in dates[:6]:
                rv = _pick(inc_m[d], ["营业额", "营运收入"])
                npv = _pick(inc_m[d], ["股东应占溢利", "除税后溢利"])
                oc = _pick(cf_m.get(d) or {}, ["经营业务现金净额", "经营产生现金"])
                ncr = round(oc / npv * 100.0, 1) if (oc is not None and npv is not None and npv > 0) else None
                periods.append({"label": _fmt_report_label(d), "date": d, "rev_yi": _yi(rv), "np_yi": _yi(npv), "ocf_yi": _yi(oc), "net_cash_ratio": ncr})

        else:  # US
            currency_unit = "美元"
            inc_m = _load_long_csv_by_date(inc_p, "ITEM_NAME")
            bal_m = _load_long_csv_by_date(bal_p, "ITEM_NAME")
            cf_m = _load_long_csv_by_date(cf_p, "ITEM_NAME")
            dates = sorted(inc_m.keys(), reverse=True)
            if not dates:
                return {"ok": False, "reason": "美股财报为空"}
            report_date = dates[0]
            report_label = f"{report_date[:4]}FY" if report_date[5:7] in ("12", "01") else report_date[:7]
            prev_d = dates[1] if len(dates) > 1 else ""
            r0, rp = inc_m[report_date], inc_m.get(prev_d) or {}
            b0, bp = bal_m.get(report_date) or {}, bal_m.get(prev_d) or {}
            c0 = cf_m.get(report_date) or {}

            rev = _pick(r0, ["营业收入", "主营收入"])
            rev_prev = _pick(rp, ["营业收入", "主营收入"])
            np_parent = _pick(r0, ["归属于母公司股东净利润", "归属于普通股股东净利润", "净利润"])
            np_prev = _pick(rp, ["归属于母公司股东净利润", "归属于普通股股东净利润", "净利润"])
            interest_exp = _pick(r0, ["利息支出"])
            rd_exp = _pick(r0, ["研发费用"])
            ocf = _pick(c0, ["经营活动产生的现金流量净额"])
            capex = _pick(c0, ["购买固定资产"])
            cash = _pick(b0, ["现金及现金等价物"])
            inventory = _pick(b0, ["存货"])
            inv_prev = _pick(bp, ["存货"])
            receiv = _pick(b0, ["应收账款"])
            total_assets = _pick(b0, ["总资产"])
            total_liab = _pick(b0, ["总负债"])
            debt_parts = [_pick(b0, [k]) or 0.0 for k in ("短期债务", "长期负债")]
            ib_debt = sum(debt_parts) if any(x > 0 for x in debt_parts) else (0.0 if total_assets else None)

            flags, kv = _evaluate_red_flags(
                m, report_label, 1.0,
                rev, rev_prev, np_parent, None, None, None,
                ocf, None, capex, rd_exp, cash, inventory, inv_prev, receiv,
                total_assets, total_liab, ib_debt, interest_exp, np_prev=np_prev, company_profile=profile,
            )
            for d in dates[:6]:
                rv = _pick(inc_m[d], ["营业收入", "主营收入"])
                npv = _pick(inc_m[d], ["归属于母公司股东净利润", "归属于普通股股东净利润", "净利润"])
                oc = _pick(cf_m.get(d) or {}, ["经营活动产生的现金流量净额"])
                ncr = round(oc / npv * 100.0, 1) if (oc is not None and npv is not None and npv > 0) else None
                periods.append({"label": d[:7], "date": d, "rev_yi": _yi(rv), "np_yi": _yi(npv), "ocf_yi": _yi(oc), "net_cash_ratio": ncr})
    except Exception as e:
        return {"ok": False, "reason": f"解析异常: {e}"}

    red_cnt = sum(1 for x in flags if x["status"] == "红雷")
    warn_cnt = sum(1 for x in flags if x["status"] == "黄警")
    res_cnt = sum(1 for x in flags if x["status"] == "可化解")

    if red_cnt >= 2:
        verdict, vlvl = "排雷警告（多项财务红雷）", "danger"
        summary = f"最新{report_label}触发 {red_cnt} 项红雷，建议严控中长期仓位、重点核查主业现金流与债务。"
    elif red_cnt == 1:
        verdict, vlvl = "局部有雷（需盯紧关键项）", "sell"
        hit = next(x["name"] for x in flags if x["status"] == "红雷")
        summary = f"最新{report_label}存在 1 项红雷（{hit}），其余相对可控，中长线需持续跟踪是否改善。"
    elif warn_cnt >= 2:
        verdict, vlvl = "质地一般（留意黄警项）", "watch"
        summary = f"最新{report_label}无硬性红雷，但有 {warn_cnt} 项黄警提示，偏中规中矩。"
    elif warn_cnt == 1:
        verdict, vlvl = "总体健康（个别待观察）", "watch"
        summary = f"最新{report_label}整体健康，仅 1 项黄警待下一季报验证。"
    else:
        verdict, vlvl = "财务扎实（主业含金量高）", "buy"
        summary = f"最新{report_label}未检出未化解红雷与明显黄警，盈利与现金流质量较扎实。"

    val_ruler, core_pe = _build_valuation_ruler(
        m,
        mkt_cap_yi,
        (kv.get("rev_yi") or 0) * 1.0 if kv.get("rev_yi") else None,
        report_date,
        kv.get("net_margin"),
        np_parent_yi=kv.get("np_parent_yi"),
        core_np_yi=kv.get("core_np_yi"),
        paper_ratio=kv.get("paper_ratio"),
    )
    kv["core_pe"] = core_pe

    out = {
        "ok": True,
        "market": m,
        "symbol": s,
        "report_date": report_date,
        "report_label": report_label,
        "currency_unit": currency_unit,
        "verdict": verdict,
        "verdict_level": vlvl,
        "summary": summary,
        "red_count": red_cnt,
        "warn_count": warn_cnt,
        "resolved_count": res_cnt,
        "red_flags": flags,
        "metrics": kv,
        "seasonality": seasonality,
        "valuation_ruler": val_ruler,
        "periods": periods,
        "company_profile": profile,
    }
    _FIN_CACHE[cache_key] = (mtime, out)
    return out


# ==============================================================================
# 3. V2 High-Win-Rate Short-Term & Mid-Term Engine (Regime Gate + 1Y Watermark)
# ==============================================================================
def compute_v2_short_mid(
    mkt: str,
    sym: str,
    bars_asc: list[dict],
    idx_closes_desc: list[float],
    ref_mkt_bear: bool,
    fund_by_code: dict,
    alerts: list[str],
    has_severe: bool,
    fin_diag: dict | None = None,
) -> tuple[dict, dict]:
    closes = [float(b["close"]) for b in bars_asc if b.get("close") is not None]
    if len(closes) < 20:
        if has_severe:
            s_r = {"rating": "高危回避 / 风险预警", "rating_level": "danger", "rating_reason": alerts[0], "risk_alerts": alerts[:3]}
            m_r = {"mid_rating": "中线回避 / 风险预警", "mid_level": "danger", "mid_reason": alerts[0], "mid_metrics": {}}
        else:
            s_r = {"rating": "数据积累中", "rating_level": "watch", "rating_reason": "历史日线不足20天，暂先观望。", "risk_alerts": alerts[:3]}
            m_r = {"mid_rating": "数据积累中", "mid_level": "watch", "mid_reason": "历史日线不足20天，暂先观望。", "mid_metrics": {}}
        return s_r, m_r

    b_last = bars_asc[-1]
    c = closes[-1]
    pc = closes[-2] if len(closes) >= 2 else c
    op = float(b_last.get("open") or c)
    pct1 = (c - pc) / pc * 100.0 if pc else 0.0
    ma5 = sum(closes[-5:]) / 5.0
    ma10 = sum(closes[-10:]) / 10.0
    ma20 = sum(closes[-20:]) / 20.0
    ma60 = sum(closes[-60:]) / 60.0 if len(closes) >= 60 else (sum(closes) / len(closes))
    pct5 = (c - closes[-6]) / closes[-6] * 100.0 if len(closes) >= 6 and closes[-6] else 0.0
    pct20 = (c - closes[-21]) / closes[-21] * 100.0 if len(closes) >= 21 and closes[-21] else None
    pct60 = (c - closes[-61]) / closes[-61] * 100.0 if len(closes) >= 61 and closes[-61] else None
    dist20 = (c - ma20) / ma20 * 100.0 if ma20 else 0.0
    dist60 = (c - ma60) / ma60 * 100.0 if ma60 else 0.0
    bias5 = (c - ma5) / ma5 * 100.0 if ma5 else 0.0
    win20 = closes[-20:]
    rng20 = (max(win20) - min(win20)) / min(win20) * 100.0 if min(win20) > 0 else 0.0
    win250 = closes[-250:]
    lo1y, hi1y = min(win250), max(win250)
    pos1y = round((c - lo1y) / (hi1y - lo1y) * 100.0, 1) if hi1y > lo1y else 50.0

    vols = [_bar_turnover(b) for b in bars_asc[-6:]]
    avg_v5 = sum(vols[:-1]) / max(1, len(vols) - 1) if len(vols) >= 2 else 0.0
    vr = round(vols[-1] / avg_v5, 2) if avg_v5 > 0 else 1.0

    alpha_20d = None
    if pct20 is not None and len(idx_closes_desc) >= 21 and idx_closes_desc[20]:
        idx_p20 = (idx_closes_desc[0] - idx_closes_desc[20]) / idx_closes_desc[20] * 100.0
        alpha_20d = round(pct20 - idx_p20, 2)

    # ---- V2 Short-Term ----
    if has_severe:
        s_rating, s_lvl, s_reason = "高危回避 / 风险预警", "danger", alerts[0]
    elif pos1y >= 70.0 and ((pct1 <= -2.0 and vr >= 1.2) or (dist20 >= 8.0 and c < op)):
        s_rating, s_lvl = "高位派发 / 减仓防守", "sell"
        s_reason = f"处于近1年 {pos1y:.0f}% 高位且出现放量下跌或高位滞涨收阴（量比{vr}），谨防主力派发，建议防守减仓。"
    elif pct1 >= 3.5 or pct5 >= 10.0 or bias5 >= 4.5:
        s_rating, s_lvl = "短线过热（勿追高）", "hold"
        s_reason = f"短期拉升较急（当日{pct1:+.1f}%，近5日{pct5:+.1f}%），回测显示此时追高易回吐，有仓可拿、没买勿追。"
    elif pos1y <= 35.0 and ((dist20 <= -5.0 and pct1 >= -0.5 and vr <= 1.15) or (pct5 <= -4.5 and pct1 >= 0.0 and c >= op and vr <= 1.2)):
        s_rating, s_lvl = "低位超跌企稳 / 试错低吸", "buy"
        s_reason = f"处于近1年 {pos1y:.0f}% 低位且抛压减轻、出现止跌企稳信号，历史上胜率最高的一档，可轻仓低吸试错。"
    elif (not ref_mkt_bear) and pos1y <= 45.0 and rng20 <= 12.0 and c >= ma20 * 0.99 and -1.5 <= pct1 <= 2.5:
        s_rating, s_lvl = "低位蓄势转强 / 逢低关注", "buy"
        s_reason = f"大盘环境尚稳、低位窄幅横盘蓄势（20日振幅{rng20:.1f}%）并站稳月均价，适合逢低关注启动。"
    elif pos1y >= 60.0 and c < ma20 and pct5 <= -2.0:
        s_rating, s_lvl = "高位转弱 / 减仓回避", "sell"
        s_reason = f"股价仍在近1年 {pos1y:.0f}% 偏高位但已跌破月均价走弱，短线注意控制回撤。"
    else:
        s_rating, s_lvl = "观望等待", "watch"
        env_tip = "大盘偏弱防守期，" if ref_mkt_bear else ""
        s_reason = f"{env_tip}目前位于近1年 {pos1y:.0f}% 水位、方向未给出高胜率低吸信号，先多看少动。"

    if alerts and not has_severe:
        s_reason = alerts[0] + "；" + s_reason

    # ---- V2 Mid-Term ----
    if has_severe:
        m_rating, m_lvl, m_reason = "中线回避 / 风险预警", "danger", alerts[0]
    elif pos1y >= 75.0 and (dist60 >= 10.0 or (pct20 is not None and pct20 >= 12.0)):
        m_rating, m_lvl = "高位透支 / 防补跌减仓", "sell"
        m_reason = f"近1年水位达 {pos1y:.0f}% 且明显偏离中期均价（{dist60:+.1f}%），回测显示高位透支极易大幅回撤，建议逢高兑现。"
    elif pos1y >= 60.0 and c < ma20:
        m_rating, m_lvl = "高位破位 / 谨慎防守", "sell"
        m_reason = f"股价在近1年 {pos1y:.0f}% 偏高位跌破月均价，中期上涨节奏被打断，先控仓防守。"
    elif pos1y <= 25.0 and dist60 <= -5.0 and pct5 >= -3.0:
        m_rating, m_lvl = "低位超跌企稳 / 分批关注", "buy"
        m_reason = f"处于近1年 {pos1y:.0f}% 深低位且跌势趋缓，历史上牛熊两市1个月胜率均明显高于基准，适合分批关注。"
    elif pos1y <= 38.0 and c >= ma20 and dist60 <= 5.0 and (pct20 is None or (-3.0 <= pct20 <= 10.0)):
        if not ref_mkt_bear:
            m_rating, m_lvl = "低位刚转强 / 顺势观察", "buy"
            m_reason = f"大盘环境配合、低位（水位{pos1y:.0f}%）刚站上月均价且涨幅未透支，中期性价比高。"
        else:
            m_rating, m_lvl = "底部修复 / 轻仓观察", "watch"
            m_reason = f"低位（水位{pos1y:.0f}%）初步企稳，但大盘仍处弱市防守期，先轻仓观察能否持续站稳。"
    elif ref_mkt_bear and (pos1y >= 55.0 or dist60 >= 6.0):
        m_rating, m_lvl = "弱市偏高 / 逢高减仓", "sell"
        m_reason = f"大盘弱市防守期，该股相对偏高（距中期均价{dist60:+.1f}%、水位{pos1y:.0f}%），谨防强势股补跌。"
    else:
        m_rating, m_lvl = "区间震荡 / 中线观望", "watch"
        m_reason = f"位于近1年 {pos1y:.0f}% 水位、多空拉锯（近1月{f'{pct20:+.1f}%' if pct20 is not None else '--'}），耐心等更明确的低位企稳信号。"

    # Financial red-flag & earnings guard on mid-term
    if not has_severe:
        if mkt == "CN":
            np_yoy = _sf((fund_by_code.get(sym) or {}).get("np_yoy"))
            if np_yoy is not None and np_yoy <= -50:
                if m_lvl == "buy":
                    m_lvl, m_rating = "watch", "业绩承压 / 谨慎观察"
                m_reason = f"业绩大幅下滑（同比{np_yoy:+.1f}%）；" + m_reason
        if fin_diag and fin_diag.get("ok") and fin_diag.get("red_count", 0) > 0:
            rc = fin_diag["red_count"]
            if m_lvl == "buy":
                m_lvl, m_rating = "watch", "财报有雷 / 降级观察"
            m_reason = f"财报检出 {rc} 项红雷；" + m_reason

    short_res = {"rating": s_rating, "rating_level": s_lvl, "rating_reason": s_reason, "risk_alerts": alerts[:3]}
    mid_res = {
        "mid_rating": m_rating,
        "mid_level": m_lvl,
        "mid_reason": m_reason,
        "mid_metrics": {
            "pct_20d": round(pct20, 2) if pct20 is not None else None,
            "pct_60d": round(pct60, 2) if pct60 is not None else None,
            "alpha_20d": alpha_20d,
            "dist_ma60": round(dist60, 2),
            "pos_1y_pct": pos1y,
            "mkt_bear": ref_mkt_bear,
            "ma20": round(ma20, 3),
            "ma60": round(ma60, 3),
        },
    }
    return short_res, mid_res


# ==============================================================================
# 4. Deep Stock Diagnosis (5-Factor Breakdown + 4 Tomorrow Trigger Prices + Gate)
# ==============================================================================
def _calc_monthly_macd_state(bars_asc: list[dict]) -> tuple[str, float | None]:
    by_ym: dict[str, float] = {}
    for b in bars_asc:
        if b.get("close") is not None:
            by_ym[str(b["date"])[:7]] = float(b["close"])
    m_closes = [by_ym[k] for k in sorted(by_ym)]
    if len(m_closes) < 8:
        return "样本不足", None
    e12 = _ema_series(m_closes, 12)
    e26 = _ema_series(m_closes, 26)
    dif = [a - b for a, b in zip(e12, e26)]
    dea = _ema_series(dif, 9)
    hist = 2.0 * (dif[-1] - dea[-1])
    return ("月线偏多" if hist >= 0 else "月线偏空"), round(hist, 3)


def _calc_weekly_trend_state(bars_asc: list[dict]) -> str:
    # Group by ISO year-week
    by_wk: dict[tuple[int, int], float] = {}
    for b in bars_asc:
        if b.get("close") is None:
            continue
        try:
            dt = datetime.strptime(str(b["date"])[:10], "%Y-%m-%d")
            iso = dt.isocalendar()
            by_wk[(iso[0], iso[1])] = float(b["close"])
        except Exception:
            continue
    wc = [by_wk[k] for k in sorted(by_wk)]
    if len(wc) < 10:
        return "震荡"
    w5 = sum(wc[-5:]) / 5.0
    w10 = sum(wc[-10:]) / 10.0
    if wc[-1] > w5 >= w10:
        return "周线多头"
    if wc[-1] < w5 <= w10:
        return "周线空头"
    return "周线震荡"


def _sma_opt(vals: list[float], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(vals)
    s = 0.0
    for i, v in enumerate(vals):
        s += v
        if i >= n:
            s -= vals[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def _std_opt(vals: list[float], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(vals)
    for i in range(n - 1, len(vals)):
        w = vals[i - n + 1 : i + 1]
        m = sum(w) / n
        out[i] = math.sqrt(sum((x - m) ** 2 for x in w) / n)
    return out


def _ema_opt(vals: list[float | None], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(vals)
    k = 2.0 / (n + 1.0)
    prev: float | None = None
    for i, v in enumerate(vals):
        if v is None:
            continue
        prev = v if prev is None else (v * k + prev * (1.0 - k))
        out[i] = prev
    return out


def _rma_opt(vals: list[float], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(vals)
    if len(vals) < n:
        return out
    prev = sum(vals[:n]) / n
    out[n - 1] = prev
    for i in range(n, len(vals)):
        prev = (prev * (n - 1) + vals[i]) / n
        out[i] = prev
    return out


def _linreg20_last(ys: list[float]) -> float:
    y_mean = sum(ys) * 0.05
    num = sum((i - 9.5) * (ys[i] - y_mean) for i in range(20))
    slope = num / 665.0
    return y_mean + slope * 9.5


def _classify_market_regime_3(idx_closes_desc: list[float], ref_mkt_bear: bool) -> dict:
    """Zero-lookahead 3-regime market classifier backed by 2024-2026 HS300 backtest."""
    cs = [float(x) for x in reversed(idx_closes_desc or []) if x is not None and float(x) > 0]
    if len(cs) >= 61:
        c = cs[-1]
        ma20 = sum(cs[-20:]) / 20.0
        ma60 = sum(cs[-60:]) / 60.0
        r20 = round((c / cs[-21] - 1.0) * 100.0, 2) if cs[-21] > 0 else 0.0
        if c > ma60 and ma20 > ma60 and r20 >= 2.0:
            return {
                "regime": "强市",
                "level": "bull",
                "idx_ret20": r20,
                "desc": "启用 SuperTrend 移动锁利 / 温和突破 / 弹簧释放；屏蔽高位死叉防卖飞。",
            }
        if c < ma60 and ma20 < ma60 and r20 <= -2.0:
            return {
                "regime": "弱市",
                "level": "bear",
                "idx_ret20": r20,
                "desc": "启用高位死叉高抛 / 蓝军绿灯恐慌止跌低吸 / SuperTrend 防深套；屏蔽一切追高突破。",
            }
        return {
            "regime": "平稳",
            "level": "mid",
            "idx_ret20": r20,
            "desc": "启用 SuperTrend 翻多波段 / 高位死叉高抛 / 区间低吸；屏蔽放量破新高防接盘。",
        }
    reg = "弱市" if ref_mkt_bear else "平稳"
    return {
        "regime": reg,
        "level": "bear" if ref_mkt_bear else "mid",
        "idx_ret20": None,
        "desc": (
            "启用高位死叉高抛 / 蓝军绿灯恐慌止跌低吸 / SuperTrend 防深套；屏蔽一切追高突破。"
            if ref_mkt_bear
            else "启用 SuperTrend 翻多波段 / 高位死叉高抛 / 区间低吸；屏蔽放量破新高防接盘。"
        ),
    }


def _safe_load_json(path: Path, default):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def compute_macro_regime_7d(
    root_dir: Path,
    idx_closes_desc: list[float],
    ref_mkt_bear: bool,
    news_rows: list | None = None,
) -> dict:
    """7-dimension macro strong/neutral/weak market regime evaluation (0 Token, 180s cache)."""
    meta = root_dir / "meta"
    idx_key = f"{len(idx_closes_desc)}:{round(idx_closes_desc[0], 2) if idx_closes_desc else 0}:{int(ref_mkt_bear)}"
    now_ts = time.time()
    if (
        _MACRO_REGIME_CACHE.get("data") is not None
        and _MACRO_REGIME_CACHE.get("key") == idx_key
        and (now_ts - float(_MACRO_REGIME_CACHE.get("ts") or 0.0)) < 180.0
    ):
        return _MACRO_REGIME_CACHE["data"]

    dims: list[dict] = []

    # 1. 外部股市 (global_indices_latest.json)
    gi_doc = _safe_load_json(meta / "global_indices_latest.json", {"items": []})
    gi_items = gi_doc.get("items") or []
    pick_syms = {"SPX", "IXIC", "HSI", "N225", "GSPC", "DJI"}
    picked = [x for x in gi_items if str(x.get("symbol") or "").upper() in pick_syms and x.get("pct_chg") is not None]
    if not picked:
        picked = [x for x in gi_items if x.get("pct_chg") is not None][:5]
    if picked:
        avg_g = round(sum(float(x["pct_chg"]) for x in picked) / len(picked), 2)
        g_sc = 1 if avg_g >= 0.45 else (-1 if avg_g <= -0.45 else 0)
        sample_g = "、".join(f"{x.get('name') or x.get('symbol')}{float(x['pct_chg']):+.2f}%" for x in picked[:3])
        dims.append({
            "key": "ext_mkt", "name": "外部股市", "score": g_sc,
            "state": "顺风" if g_sc > 0 else ("逆风" if g_sc < 0 else "中性"),
            "detail": f"均值 {avg_g:+.2f}%（{sample_g}）",
        })
    else:
        dims.append({"key": "ext_mkt", "name": "外部股市", "score": 0, "state": "中性", "detail": "暂无最新外盘快照"})

    # 2. 汇债市 (three_layer_latest.json + macro_latest.json)
    tl_doc = _safe_load_json(meta / "three_layer_latest.json", {})
    macro_doc = _safe_load_json(meta / "macro_latest.json", {"items": []})
    macro_map = {str(x.get("key") or ""): x for x in (macro_doc.get("items") or [])}
    fx_d = tl_doc.get("fx") or {}
    cnh = fx_d.get("usdcnh") or {}
    cnh_p = _sf(cnh.get("price"))
    cnh_chg = _sf(cnh.get("pct_chg"))
    cn10y = _sf((macro_map.get("CN10Y") or {}).get("value"))
    spread_bps = _sf((macro_map.get("CN_US_10Y_SPREAD") or {}).get("value"))
    fx_sc = 0
    fx_parts = []
    if cnh_p is not None:
        fx_parts.append(f"离岸人民币 {cnh_p:.4f}" + (f"({cnh_chg:+.2f}%)" if cnh_chg is not None else ""))
        if cnh_chg is not None:
            if cnh_chg <= -0.15:
                fx_sc += 1
            elif cnh_chg >= 0.20:
                fx_sc -= 1
    if spread_bps is not None:
        fx_parts.append(f"中美利差 {spread_bps:.0f}bps")
        if spread_bps <= -300:
            fx_sc -= 1
    if cn10y is not None:
        fx_parts.append(f"CN10Y {cn10y:.2f}%")
    fx_sc = max(-1, min(1, fx_sc))
    dims.append({
        "key": "fx_bond", "name": "汇债市", "score": fx_sc,
        "state": "顺风" if fx_sc > 0 else ("逆风" if fx_sc < 0 else "中性"),
        "detail": " · ".join(fx_parts) if fx_parts else "暂无汇债最新数据",
    })

    # 3. 贸易问题 (news_rows + hot_topics_tracker.json)
    ht_doc = _safe_load_json(meta / "hot_topics_tracker.json", {})
    text_pool = [str(t or "") for _, t in (news_rows or [])[:400]]
    text_pool.extend(str(x.get("topic") or "") for x in (ht_doc.get("topics") or [])[:25])
    neg_trade_kws = ("关税", "制裁", "芯片管制", "出口管制", "贸易战", "贸易摩擦", "加征", "封锁", "实体清单", "禁令", "脱钩")
    pos_trade_kws = ("取消关税", "豁免", "贸易缓和", "达成协议", "放宽管制", "恢复出口", "经贸合作")
    neg_hits = [k for k in neg_trade_kws if any(k in t for t in text_pool)]
    pos_hits = [k for k in pos_trade_kws if any(k in t for t in text_pool)]
    tr_sc = -1 if (len(neg_hits) >= 2 and len(neg_hits) > len(pos_hits)) else (1 if (len(pos_hits) >= 1 and len(pos_hits) > len(neg_hits)) else 0)
    tr_detail = (
        f"检出摩擦词：{', '.join(neg_hits[:3])}（压制科技/出口情绪）" if tr_sc < 0
        else (f"检出缓和词：{', '.join(pos_hits[:3])}" if tr_sc > 0 else "近期无显著升级的关税/制裁新冲击")
    )
    dims.append({
        "key": "trade", "name": "贸易问题", "score": tr_sc,
        "state": "顺风" if tr_sc > 0 else ("逆风" if tr_sc < 0 else "中性"),
        "detail": tr_detail,
    })

    # 4. 经济指标 (long_cycle_latest.json + macro_latest.json)
    lc_doc = _safe_load_json(meta / "long_cycle_latest.json", {})
    mc = lc_doc.get("macro_cycle") or {}
    pmi_v = _sf((macro_map.get("CN_PMI_MFG") or {}).get("value"))
    ppi_v = _sf((mc.get("ppi") or {}).get("latest"))
    cpi_v = _sf((mc.get("cpi") or {}).get("latest"))
    mm_v = _sf((mc.get("m1_m2") or {}).get("latest"))
    ec_pts = 0
    ec_parts = []
    if pmi_v is not None:
        ec_parts.append(f"PMI {pmi_v:.1f}")
        ec_pts += 1 if pmi_v >= 50.2 else (-1 if pmi_v < 49.6 else 0)
    if ppi_v is not None:
        ec_parts.append(f"PPI {ppi_v:+.1f}%")
        ec_pts += 1 if ppi_v > 0.5 else (-1 if ppi_v < -1.0 else 0)
    if cpi_v is not None:
        ec_parts.append(f"CPI {cpi_v:+.1f}%")
    if mm_v is not None:
        ec_parts.append(f"M1-M2 {mm_v:+.1f}%")
        if mm_v < -2.0:
            ec_pts -= 1
        elif mm_v >= 0:
            ec_pts += 1
    ec_sc = 1 if ec_pts >= 1 else (-1 if ec_pts <= -1 else 0)
    stage_txt = str(mc.get("cycle_stage") or "").strip()
    dims.append({
        "key": "econ", "name": "经济指标", "score": ec_sc,
        "state": "顺风" if ec_sc > 0 else ("逆风" if ec_sc < 0 else "中性"),
        "detail": (f"{stage_txt}｜" if stage_txt else "") + (" · ".join(ec_parts) if ec_parts else "暂无宏观指标"),
    })

    # 5. 宽基 ETF 与期货 (nt_etf_matrix.json + three_layer IF basis)
    nt_doc = _safe_load_json(meta / "nt_etf_matrix.json", {})
    nt_verdict = str(nt_doc.get("total_verdict") or nt_doc.get("resonance") or "")
    if_b = tl_doc.get("if_basis") or {}
    if_ann = _sf((if_b.get("main") or {}).get("ann_basis_pct"))
    etf_sc = 0
    etf_parts = []
    if nt_verdict:
        etf_parts.append(f"宽基:{nt_verdict}")
        if "流入" in nt_verdict and "流出" not in nt_verdict:
            etf_sc += 1
        elif "流出" in nt_verdict:
            etf_sc -= 1
    if if_ann is not None:
        etf_parts.append(f"IF年化基差 {if_ann:+.2f}%")
        if if_ann <= -6.0:
            etf_sc -= 1
        elif if_ann >= 1.0:
            etf_sc += 1
    etf_sc = max(-1, min(1, etf_sc))
    dims.append({
        "key": "etf_fut", "name": "ETF与期货", "score": etf_sc,
        "state": "顺风" if etf_sc > 0 else ("逆风" if etf_sc < 0 else "中性"),
        "detail": (" · ".join(etf_parts) + "（代理≠实锤）") if etf_parts else "暂无宽基/期货数据",
    })

    # 6. 资金面 (repo_rates_latest.json + option PCR)
    repo_doc = _safe_load_json(meta / "repo_rates_latest.json", {})
    fdr = _sf((repo_doc.get("fdr007") or repo_doc.get("items", [{}])[0] if isinstance(repo_doc.get("items"), list) and repo_doc.get("items") else {}).get("value")) if isinstance(repo_doc, dict) else None
    if fdr is None:
        # Try direct latest structure from three_layer or repo_rates
        fdr = _sf(repo_doc.get("fdr007_latest")) if isinstance(repo_doc, dict) else None
    pcr_d = tl_doc.get("option_pcr") or {}
    oi_pcr = _sf(pcr_d.get("oi_pcr"))
    liq_sc = 0
    liq_parts = []
    if fdr is not None:
        liq_parts.append(f"FDR007 {fdr:.2f}%")
        liq_sc += 1 if fdr <= 1.45 else (-1 if fdr >= 1.85 else 0)
    if oi_pcr is not None:
        liq_parts.append(f"300期权持仓PCR {oi_pcr:.2f}")
        if oi_pcr < 0.72:
            liq_parts.append("买涨盘偏热未洗透")
    if not liq_parts:
        liq_parts.append("资金价格常态（详见三层环境层）")
    liq_sc = max(-1, min(1, liq_sc))
    dims.append({
        "key": "liquidity", "name": "资金面", "score": liq_sc,
        "state": "顺风" if liq_sc > 0 else ("逆风" if liq_sc < 0 else "中性"),
        "detail": " · ".join(liq_parts),
    })

    # 7. 政策面与指数趋势
    pos_pol_kws = ("降准", "降息", "稳增长", "财政发力", "特别国债", "以旧换新", "支持民营", "回购增持", "利好")
    neg_pol_kws = ("收紧", "调控", "监管趋严", "从严", "严查", "暂停IPO")
    p_hit = sum(1 for k in pos_pol_kws if any(k in t for t in text_pool))
    n_hit = sum(1 for k in neg_pol_kws if any(k in t for t in text_pool))
    cs = [float(x) for x in reversed(idx_closes_desc or []) if x is not None and float(x) > 0]
    idx_ret20 = None
    idx_trend = "震荡"
    idx_sc = 0
    if len(cs) >= 61:
        c = cs[-1]
        ma20 = sum(cs[-20:]) / 20.0
        ma60 = sum(cs[-60:]) / 60.0
        idx_ret20 = round((c / cs[-21] - 1.0) * 100.0, 2) if cs[-21] > 0 else 0.0
        if c > ma60 and ma20 > ma60 and idx_ret20 >= 2.0:
            idx_trend, idx_sc = "强趋势", 1
        elif c < ma60 and ma20 < ma60 and idx_ret20 <= -2.0:
            idx_trend, idx_sc = "弱趋势", -1
    elif ref_mkt_bear:
        idx_trend, idx_sc = "偏弱", -1
    pol_bias = 1 if p_hit > n_hit + 1 else (-1 if n_hit > p_hit else 0)
    p7_sc = max(-1, min(1, idx_sc + pol_bias)) if idx_sc != 0 else pol_bias
    dims.append({
        "key": "policy_trend", "name": "政策与指数趋势", "score": p7_sc,
        "state": "顺风" if p7_sc > 0 else ("逆风" if p7_sc < 0 else "中性"),
        "detail": f"指数{idx_trend}" + (f"(近20日{idx_ret20:+.2f}%)" if idx_ret20 is not None else "") + f" · 政策偏多词{p_hit}/偏紧{n_hit}",
    })

    total_score = sum(d["score"] for d in dims)
    if (idx_sc == 1 and total_score >= 1) or total_score >= 3:
        regime, reg_level = "强市", "bull"
        rule_desc = "启用 SuperTrend 移动锁利 / 温和突破 / 弹簧释放；屏蔽高位死叉防卖飞。"
    elif (idx_sc == -1 and total_score <= -1) or total_score <= -2:
        regime, reg_level = "弱市", "bear"
        rule_desc = "启用高位死叉高抛 / 蓝军绿灯恐慌止跌低吸 / SuperTrend 防深套；屏蔽一切追高突破。"
    else:
        regime, reg_level = "平稳", "mid"
        rule_desc = "启用 SuperTrend 翻多波段 / 高位死叉高抛 / 区间低吸；屏蔽放量破新高防接盘。"

    bull_n = sum(1 for d in dims if d["score"] > 0)
    bear_n = sum(1 for d in dims if d["score"] < 0)
    summary = f"7维评估总分 {total_score:+d}/7（顺风 {bull_n} · 逆风 {bear_n} · 中性 {7 - bull_n - bear_n}）→ 判定「{regime}」。"
    out = {
        "ok": True,
        "regime": regime,
        "level": reg_level,
        "score": total_score,
        "idx_ret20": idx_ret20,
        "desc": rule_desc,
        "summary": summary,
        "dims": dims,
    }
    _MACRO_REGIME_CACHE["ts"] = now_ts
    _MACRO_REGIME_CACHE["key"] = idx_key
    _MACRO_REGIME_CACHE["data"] = out
    return out


def compute_tv_regime_signals(
    bars_asc: list[dict],
    idx_closes_desc: list[float],
    ref_mkt_bear: bool,
    blue_red_count: int = 0,
    macro_regime_override: dict | None = None,
) -> dict:
    """Compute TradingView core indicators gated by the 3-regime matrix (100 stocks x 3y verified)."""
    valid = [b for b in bars_asc if b.get("close") is not None and float(b["close"]) > 0]
    n = len(valid)
    reg_info = macro_regime_override if (macro_regime_override and macro_regime_override.get("regime")) else _classify_market_regime_3(idx_closes_desc, ref_mkt_bear)
    reg = reg_info["regime"]
    if n < 50:
        return {"ok": False, "regime": reg, "regime_rule": reg_info["desc"], "reason": "日线不足50天"}

    opens = [float(b.get("open") or b["close"]) for b in valid]
    highs = [float(b.get("high") or b["close"]) for b in valid]
    lows = [float(b.get("low") or b["close"]) for b in valid]
    closes = [float(b["close"]) for b in valid]
    vols = [float(b.get("volume") or 0.0) for b in valid]

    # 1. SuperTrend (ATR10, mult=3.0)
    tr = [highs[0] - lows[0]] + [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, n)
    ]
    atr10 = _rma_opt(tr, 10)
    st_dir = [1] * n
    fu: list[float | None] = [None] * n
    fl: list[float | None] = [None] * n
    for i in range(n):
        if atr10[i] is None:
            continue
        hl2 = (highs[i] + lows[i]) * 0.5
        bu = hl2 + 3.0 * atr10[i]
        bl = hl2 - 3.0 * atr10[i]
        if i == 0 or fu[i - 1] is None:
            fu[i], fl[i] = bu, bl
            st_dir[i] = 1 if closes[i] >= hl2 else -1
        else:
            fu[i] = bu if (bu < fu[i - 1] or closes[i - 1] > fu[i - 1]) else fu[i - 1]
            fl[i] = bl if (bl > fl[i - 1] or closes[i - 1] < fl[i - 1]) else fl[i - 1]
            if st_dir[i - 1] == -1 and closes[i] > fu[i]:
                st_dir[i] = 1
            elif st_dir[i - 1] == 1 and closes[i] < fl[i]:
                st_dir[i] = -1
            else:
                st_dir[i] = st_dir[i - 1]

    c_now = closes[-1]
    st_line_raw = fl[-1] if st_dir[-1] == 1 else fu[-1]
    st_line = round(st_line_raw, 3) if st_line_raw is not None else None
    st_dist_pct = round((st_line - c_now) / c_now * 100.0, 2) if (st_line is not None and c_now > 0) else None
    st_dir_label = "绿多持有" if st_dir[-1] == 1 else "红空防守"
    st_flip_up = (n >= 2 and st_dir[-1] == 1 and st_dir[-2] == -1)
    st_flip_dn = (n >= 2 and st_dir[-1] == -1 and st_dir[-2] == 1)

    # 2. LazyBear Squeeze Momentum (BB20,2.0 vs KC20,1.5)
    atr20 = _sma_opt(tr, 20)
    bb_mid = _sma_opt(closes, 20)
    bb_std = _std_opt(closes, 20)
    sqz_on = [False] * n
    delta_arr = [0.0] * n
    for i in range(19, n):
        assert bb_mid[i] is not None and bb_std[i] is not None and atr20[i] is not None
        sqz_on[i] = (
            (bb_mid[i] - 2.0 * bb_std[i] > bb_mid[i] - 1.5 * atr20[i])
            and (bb_mid[i] + 2.0 * bb_std[i] < bb_mid[i] + 1.5 * atr20[i])
        )
        hh = max(highs[i - 19 : i + 1])
        ll = min(lows[i - 19 : i + 1])
        delta_arr[i] = closes[i] - ((hh + ll) * 0.5 + bb_mid[i]) * 0.5
    sqz_mom_now = _linreg20_last(delta_arr[-20:]) if n >= 39 else None
    sqz_mom_prev = _linreg20_last(delta_arr[-21:-1]) if n >= 40 else None
    was_sqz_on = any(sqz_on[-4:-1])
    sqz_fire_up = bool(
        was_sqz_on
        and (not sqz_on[-1])
        and sqz_mom_now is not None
        and sqz_mom_prev is not None
        and sqz_mom_now > 0
        and sqz_mom_now > sqz_mom_prev
    )
    if sqz_on[-1]:
        sqz_state = "弹簧压紧蓄力"
    elif sqz_fire_up:
        sqz_state = "刚释放向上"
    elif (sqz_mom_now or 0.0) > 0:
        sqz_state = "动量偏强"
    else:
        sqz_state = "动量偏弱"

    # 3. CM Williams Vix Fix (pd=22, bbl=20, mult=2.0, lb=50, ph=0.85)
    wvf = [0.0] * n
    for i in range(n):
        hc = max(closes[max(0, i - 21) : i + 1])
        wvf[i] = (hc - lows[i]) / hc * 100.0 if hc > 0 else 0.0
    wvf_ma = _sma_opt(wvf, 20)
    wvf_sd = _std_opt(wvf, 20)
    wvf_flag = [False] * n
    for i in range(49, n):
        assert wvf_ma[i] is not None and wvf_sd[i] is not None
        wvf_flag[i] = (wvf[i] >= wvf_ma[i] + 2.0 * wvf_sd[i]) or (wvf[i] >= max(wvf[i - 49 : i + 1]) * 0.85 and wvf[i] >= 5.0)
    wvf_now = round(wvf[-1], 1)
    wvf_recover = bool(n >= 2 and wvf_flag[-2] and (wvf[-1] < wvf[-2] or closes[-1] > opens[-1]))

    # 4. Donchian 20d breakout + volume ratio (vs prev 20d avg)
    don_high = max(highs[-21:-1])
    prev_vols = [v for v in vols[-21:-1] if v > 0]
    vol_ratio_20d = round(vols[-1] / (sum(prev_vols) / len(prev_vols)), 2) if (prev_vols and vols[-1] > 0) else None
    don_break = c_now > don_high
    don_vol = bool(don_break and vol_ratio_20d is not None and vol_ratio_20d >= 1.5)
    don_novol = bool(don_break and not don_vol)

    # 5. WaveTrend (n1=10, n2=21)
    ap = [(highs[i] + lows[i] + closes[i]) / 3.0 for i in range(n)]
    esa = _ema_opt(ap, 10)
    dd = _ema_opt([abs(ap[i] - esa[i]) if esa[i] is not None else 0.0 for i in range(n)], 10)
    ci: list[float | None] = [
        (ap[i] - esa[i]) / (0.015 * dd[i]) if (esa[i] is not None and dd[i] and dd[i] > 0) else 0.0
        for i in range(n)
    ]
    wt1_s = _ema_opt(ci, 21)
    wt2_s = _sma_opt([x if x is not None else 0.0 for x in wt1_s], 4)
    wt1_now = round(wt1_s[-1], 1) if wt1_s[-1] is not None else None
    wt_buy = bool(
        wt1_s[-1] is not None and wt1_s[-2] is not None and wt2_s[-1] is not None and wt2_s[-2] is not None
        and wt1_s[-2] <= wt2_s[-2] and wt1_s[-1] > wt2_s[-1] and wt1_s[-1] < -40
    )
    wt_sell = bool(
        wt1_s[-1] is not None and wt1_s[-2] is not None and wt2_s[-1] is not None and wt2_s[-2] is not None
        and wt1_s[-2] >= wt2_s[-2] and wt1_s[-1] < wt2_s[-1] and wt1_s[-1] > 50
    )

    # 6. V2 low dip signal (120d watermark <= 35% & close crosses above MA5)
    lo120 = min(lows[max(0, n - 121) :])
    hi120 = max(highs[max(0, n - 121) :])
    pos120 = (c_now - lo120) / (hi120 - lo120) * 100.0 if hi120 > lo120 else 50.0
    ma5_now = sum(closes[-5:]) / 5.0
    ma5_prev = sum(closes[-6:-1]) / 5.0
    v2_low_dip = bool(pos120 <= 35.0 and c_now > ma5_now and c_now > opens[-1] and closes[-2] <= ma5_prev)

    active: list[dict] = []
    muted: list[dict] = []
    blue_blocked = blue_red_count > 0

    def _add_buy(name: str, detail: str):
        if blue_blocked:
            active.append({"name": f"{name}（蓝军熔断）", "bias": "warn", "detail": f"{detail} 但蓝军有 {blue_red_count} 项红雷，已拦截抄底，严禁当好股死扛。"})
        else:
            active.append({"name": name, "bias": "buy", "detail": detail})

    # Regime-gated dispatch (calibrated with 18-year 6-window historical backtest: 2008/2014-15/2015/2016/2019-21/2024-25)
    if reg == "强市":
        if st_flip_up:
            _add_buy("SuperTrend 翻多持有（核心武器）", f"18年6窗口全胜/持平基准；防守线 {st_line} 上移保护，回踩保留核心底仓不轻易空仓。")
        if v2_low_dip:
            _add_buy("低位回踩企稳低吸（核心武器）", "18年回测强反弹/牛市胜率领先（2008 99%、2014-15 92%、2024-25 66%~83%）。")
        if wt_buy:
            _add_buy("WaveTrend 低位金叉（补涨观察）", "18年回测在灾后强反弹与结构牛补涨段胜率显著，轻仓分批参考（震荡防买弱）。")
        if don_novol:
            active.append({"name": "温和突破20日新高", "bias": "buy", "detail": "强市缩/平量突破20日高点（优于天量追高，3年回测20日胜率 50.9%）。"})
        if sqz_fire_up:
            active.append({"name": "弹簧蓄力释放向上", "bias": "buy", "detail": "压缩变盘向上释放，强市顺势观察。"})
        if wt_sell:
            muted.append({"name": "高位死叉高抛", "reason": "18年实测强市20日卖飞率高达 63.8%~72.7%（2008/2014-15/2024-25），已自动屏蔽，改守核心底仓。"})
        if don_vol:
            muted.append({"name": "天量突破20日新高", "reason": "18年6个历史窗口全部跑输基准（2008落后-19.3pp，2016落后-15.4pp），全环境禁止当天追高。"})
    elif reg == "平稳":
        if st_flip_up:
            _add_buy("SuperTrend 波段翻多（核心武器）", "18年6窗口全胜/持平基准（平稳市20日胜率55%~97%），优先作为波段上车点。")
        if wt_buy:
            _add_buy("WaveTrend 低位金叉（核心武器）", "18年回测在5/6窗口大幅领先基准（2015 78%、2016 72%、2024-25 72%）。")
        if v2_low_dip:
            _add_buy("低位企稳低吸（核心武器）", "18年全天候高胜率低吸点，按箱体纪律分批。")
        if wt_sell:
            active.append({"name": "高位死叉降档预警", "bias": "sell", "detail": "平稳市仅减浮仓至 5–6 成底仓（防震荡牛反复洗下车踏空），勿轻易空仓。"})
        if don_vol:
            muted.append({"name": "天量突破20日新高", "reason": "18年6个历史窗口全部跑输基准（箱体顶接盘陷阱），全环境禁止当天追高。"})
        if sqz_fire_up:
            muted.append({"name": "弹簧释放向上", "reason": "平稳市假突破偏多（20日胜率 45.9%），仅作方向观察。"})
    else:  # 弱市
        if wt_sell:
            active.append({"name": "高位死叉坚决逃顶", "bias": "sell", "detail": "弱市/熔断震荡期20日~60日躲跌率达 62.3%~80.8%，坚决防派发。"})
        if wvf_recover:
            _add_buy("恐慌极值后止跌修复", f"Vix Fix 极值回落/收阳（弱市20日胜率 54.9%~77.3%，须蓝军无红雷）。")
        elif wvf_flag[-1]:
            if blue_blocked:
                active.append({"name": "恐慌极值（蓝军熔断）", "bias": "warn", "detail": f"当前恐慌读数 {wvf_now}，但蓝军有 {blue_red_count} 项红雷，严禁接飞刀！"})
            else:
                active.append({"name": "恐慌极值观察", "bias": "watch", "detail": f"恐慌读数 {wvf_now}，等次日止跌收阳/恐慌柱回落再评估。"})
        if v2_low_dip:
            _add_buy("低位错杀低吸（核心武器）", "弱市低位企稳（2015 68%、2016 74%、2024-25 83%），严守蓝军无雷分批。")
        if wt_buy:
            _add_buy("WaveTrend 低位金叉（核心武器）", "弱市恐慌后20日胜率高（2015 81%、2016 80%、2024-25 79%），轻仓搏修复。")
        if st_flip_dn:
            active.append({"name": "SuperTrend 翻空防守", "bias": "sell", "detail": f"弱市破趋势防守线 {st_line}，允许彻底空仓避深套。"})
        if don_vol:
            muted.append({"name": "天量突破20日新高", "reason": "18年6个历史窗口全部跑输基准，弱市更是追高陷阱，全环境禁止当天追高。"})
        if don_novol or sqz_fire_up:
            muted.append({"name": "突破/弹簧释放信号", "reason": "弱市右侧突破假动作多（20日胜率 43%），已自动屏蔽。"})

    if not active and st_dir[-1] == -1:
        active.append({"name": "趋势线下方防守", "bias": "watch", "detail": f"现价位于 SuperTrend 反转线 {st_line} 下方，暂不急于左侧重仓。"})

    # Add concise watch badge when WaveTrend is approaching overbought (>45) in non-strong market
    if reg != "强市" and (wt1_now is not None and wt1_now >= 45 and not wt_sell):
        active.append({"name": "动能逼近高位警戒", "bias": "warn", "detail": f"WaveTrend 读数 {wt1_now}（>50易触发死叉回落），当前环境慎追高。"})

    return {
        "ok": True,
        "regime": reg,
        "regime_level": reg_info["level"],
        "idx_ret20": reg_info["idx_ret20"],
        "regime_rule": reg_info["desc"],
        "blue_blocked": blue_blocked,
        "metrics": {
            "st_dir": st_dir_label,
            "st_line": st_line,
            "st_dist_pct": st_dist_pct,
            "sqz_state": sqz_state,
            "wvf": wvf_now,
            "wvf_hot": bool(wvf_flag[-1]),
            "wt1": wt1_now,
            "vol_ratio_20d": vol_ratio_20d,
        },
        "active_signals": active,
        "muted_signals": muted,
    }


def compute_stock_deep_diag(
    mkt: str,
    sym: str,
    bars_asc: list[dict],
    idx_closes_desc: list[float],
    ref_mkt_bear: bool,
    fin_diag: dict | None,
    short_res: dict,
    mid_res: dict,
    macro_regime_override: dict | None = None,
) -> dict:
    closes = [float(b["close"]) for b in bars_asc if b.get("close") is not None]
    if len(closes) < 25:
        return {"ok": False, "reason": "日线不足25天，无法做五维拆解"}

    c = closes[-1]
    op = float(bars_asc[-1].get("open") or c)
    pc = closes[-2]
    pct1 = (c - pc) / pc * 100.0 if pc else 0.0
    ma5 = sum(closes[-5:]) / 5.0
    ma10 = sum(closes[-10:]) / 10.0
    ma20 = sum(closes[-20:]) / 20.0
    ma60 = sum(closes[-60:]) / 60.0 if len(closes) >= 60 else ma20
    pct5 = (c - closes[-6]) / closes[-6] * 100.0 if len(closes) >= 6 and closes[-6] else 0.0
    win20 = closes[-20:]
    rng20 = (max(win20) - min(win20)) / min(win20) * 100.0 if min(win20) > 0 else 0.0
    win250 = closes[-250:]
    pos1y = (c - min(win250)) / (max(win250) - min(win250)) * 100.0 if max(win250) > min(win250) else 50.0

    # ---- 4 Exact Tomorrow Closing Trigger Prices ----
    ma5_next = round(sum(closes[-4:]) / 4.0, 3)   # close == ma5_next keeps price right on MA5
    ma10_next = round(sum(closes[-9:]) / 9.0, 3)
    ma20_next = round(sum(closes[-19:]) / 19.0, 3)

    # Exact closed-form MACD histogram flip price
    a12, a26, a9 = 2.0 / 13.0, 2.0 / 27.0, 2.0 / 10.0
    e12_s = _ema_series(closes, 12)
    e26_s = _ema_series(closes, 26)
    dif_s = [a - b for a, b in zip(e12_s, e26_s)]
    dea_s = _ema_series(dif_s, 9)
    hist_now = 2.0 * (dif_s[-1] - dea_s[-1])
    e12_now, e26_now, dea_now = e12_s[-1], e26_s[-1], dea_s[-1]
    macd_crit = (dea_now - ((1.0 - a12) * e12_now - (1.0 - a26) * e26_now)) / (a12 - a26)
    macd_crit = round(macd_crit, 3) if macd_crit > 0 else None
    macd_dist_pct = round((macd_crit - c) / c * 100.0, 2) if (macd_crit is not None and c > 0) else None

    # Simulate flat closing at `c` to find how many days until MACD flips sign
    flat_days = None
    fe12, fe26, fdea = e12_now, e26_now, dea_now
    cur_sign = 1 if hist_now >= 0 else -1
    for d in range(1, 31):
        fe12 = a12 * c + (1.0 - a12) * fe12
        fe26 = a26 * c + (1.0 - a26) * fe26
        fdif = fe12 - fe26
        fdea = a9 * fdif + (1.0 - a9) * fdea
        if (1 if (fdif - fdea) >= 0 else -1) != cur_sign:
            flat_days = d
            break

    # ---- 20D Annualized Volatility Percentile Gate ----
    rets = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes)) if closes[i - 1] > 0 and closes[i] > 0]
    vol20_list = []
    for i in range(19, len(rets)):
        seg = rets[i - 19:i + 1]
        mu = sum(seg) / 20.0
        sd = math.sqrt(sum((x - mu) ** 2 for x in seg) / 20.0) * math.sqrt(252.0) * 100.0
        vol20_list.append(sd)
    vol_now = round(vol20_list[-1], 1) if vol20_list else None
    vol_pct_rank = None
    if vol_now is not None and len(vol20_list) >= 10:
        vol_pct_rank = round(sum(1 for x in vol20_list if x <= vol_now) / len(vol20_list) * 100.0, 0)
    vol_gate_open = bool(vol_pct_rank is not None and vol_pct_rank >= 50)

    # ---- Multi-timeframe States ----
    daily_state = "日线偏多" if hist_now >= 0 else "日线偏空"
    weekly_state = _calc_weekly_trend_state(bars_asc)
    monthly_state, monthly_hist = _calc_monthly_macd_state(bars_asc)

    # ---- Pattern Recognition ----
    ma_vals = [ma5, ma10, ma20, ma60]
    ma_spread = (max(ma_vals) - min(ma_vals)) / min(ma_vals) * 100.0 if min(ma_vals) > 0 else 99.0
    vols = [_bar_turnover(b) for b in bars_asc[-6:]]
    avg_v5 = sum(vols[:-1]) / max(1, len(vols) - 1) if len(vols) >= 2 else 0.0
    vr = vols[-1] / avg_v5 if avg_v5 > 0 else 1.0
    hi20_prev = max(closes[-21:-1]) if len(closes) >= 21 else max(closes[:-1])
    patterns = []
    if ma_spread <= 6.5 and pos1y <= 55:
        patterns.append("低位均线粘合蓄势")
    if pos1y <= 35 and pct5 <= -4.0 and c >= op and vr <= 1.2:
        patterns.append("低位企稳反抽")
    if c > hi20_prev and vr >= 1.2 and pos1y <= 75:
        patterns.append("箱体放量突破")
    if pos1y >= 70 and ((pct1 <= -2.0 and vr >= 1.2) or (c < op and c > ma20 * 1.08)):
        patterns.append("高位滞涨派发")
    if pos1y <= 30 and rng20 <= 12:
        patterns.append("低波动磨底")
    if not patterns:
        patterns.append("常规震荡")

    # ---- 5-Dimension Factor Breakdown (/100) ----
    # 1. Position & Safety Margin (/25)
    f_pos = 23 if pos1y <= 25 else (19 if pos1y <= 40 else (13 if pos1y <= 60 else (8 if pos1y <= 75 else 3)))
    if pct1 >= 4.0:
        f_pos = max(0, f_pos - 4)
    f_pos_note = f"近1年水位 {pos1y:.0f}%" + ("，安全垫厚" if pos1y <= 35 else ("，位置偏高防追" if pos1y >= 70 else "，中性区"))

    # 2. Funds & Volume-Price (/25)
    f_fund = 12
    if pos1y <= 40 and pct1 >= 0 and vr <= 1.2:
        f_fund = 21
    elif pos1y <= 45 and pct1 >= 0.5 and vr >= 1.2:
        f_fund = 22
    elif pos1y >= 70 and pct1 < 0 and vr >= 1.2:
        f_fund = 4
    elif c >= ma20 and pct1 >= 0:
        f_fund = 16
    elif c < ma20 and pct1 < -1.5:
        f_fund = 7
    f_fund_note = f"量比 {vr:.2f}x · 今日 {pct1:+.2f}%" + ("（低位有承接）" if f_fund >= 19 else ("（高位有抛压）" if f_fund <= 6 else ""))

    # 3. Daily / Weekly / Monthly Resonance (/20)
    f_mtf = 0
    f_mtf += 7 if hist_now >= 0 else 2
    f_mtf += 7 if weekly_state == "周线多头" else (4 if weekly_state == "周线震荡" else 1)
    f_mtf += 6 if monthly_state == "月线偏多" else 2
    f_mtf_note = f"{daily_state} · {weekly_state} · {monthly_state}"

    # 4. Financial & Cashflow Quality (/20)
    if fin_diag and fin_diag.get("ok"):
        rc = fin_diag.get("red_count", 0)
        wc = fin_diag.get("warn_count", 0)
        f_fin = max(2, min(20, 18 - rc * 6 - wc * 3 + (2 if fin_diag.get("resolved_count", 0) > 0 and rc == 0 else 0)))
        f_fin_note = f"{fin_diag.get('report_label','')}：红雷 {rc} / 黄警 {wc}（{fin_diag.get('verdict','')}）"
    else:
        f_fin = 10
        f_fin_note = "暂无三张财报 CSV，暂给中性分 10"

    # 5. Classic Pattern Score (/10)
    if "低位均线粘合蓄势" in patterns or "低位企稳反抽" in patterns or "箱体放量突破" in patterns:
        f_pat = 8 if "高位滞涨派发" not in patterns else 3
    elif "高位滞涨派发" in patterns:
        f_pat = 2
    else:
        f_pat = 5
    f_pat_note = "、".join(patterns)

    total_score = f_pos + f_fund + f_mtf + f_fin + f_pat
    blue_red_cnt = int((fin_diag or {}).get("red_count") or 0) if (fin_diag and fin_diag.get("ok")) else 0
    tv_signals = compute_tv_regime_signals(
        bars_asc, idx_closes_desc, ref_mkt_bear, blue_red_count=blue_red_cnt,
        macro_regime_override=macro_regime_override,
    )

    return {
        "ok": True,
        "total_score": total_score,
        "factors": [
            {"key": "pos", "name": "位置与安全边际", "score": f_pos, "max": 25, "color": "#0d9488", "note": f_pos_note},
            {"key": "fund", "name": "资金与量价承接", "score": f_fund, "max": 25, "color": "#2563eb", "note": f_fund_note},
            {"key": "mtf", "name": "日/周/月多周期共振", "score": f_mtf, "max": 20, "color": "#7c3aed", "note": f_mtf_note},
            {"key": "fin", "name": "财报与现金流排雷", "score": f_fin, "max": 20, "color": "#ea580c", "note": f_fin_note},
            {"key": "pat", "name": "经典形态识别", "score": f_pat, "max": 10, "color": "#475569", "note": f_pat_note},
        ],
        "patterns": patterns,
        "triggers": {
            "close_now": round(c, 3),
            "ma5_price": ma5_next,
            "ma5_dist_pct": round((ma5_next - c) / c * 100.0, 2),
            "ma10_price": ma10_next,
            "ma10_dist_pct": round((ma10_next - c) / c * 100.0, 2),
            "ma20_price": ma20_next,
            "ma20_dist_pct": round((ma20_next - c) / c * 100.0, 2),
            "macd_hist_now": round(hist_now, 3),
            "macd_state": "红柱（偏强）" if hist_now >= 0 else "绿柱（偏弱）",
            "macd_crit_label": "翻绿临界价" if hist_now >= 0 else "翻红临界价",
            "macd_crit_price": macd_crit,
            "macd_dist_pct": macd_dist_pct,
            "flat_turn_days": flat_days,
        },
        "regime": {
            "monthly_state": monthly_state,
            "monthly_hist": monthly_hist,
            "weekly_state": weekly_state,
            "vol_20d_ann": vol_now,
            "vol_pct_rank": vol_pct_rank,
            "vol_gate_open": vol_gate_open,
            "mkt_bear": ref_mkt_bear,
        },
        "tv_signals": tv_signals,
    }


def _infer_cycle_type(name: str, business: str, sector_names: list[str]) -> tuple[str, str]:
    blob = f"{name} {business} {' '.join(sector_names)}"
    if any(k in blob for k in ("水电", "电力", "银行", "红利", "公用事业", "高速")):
        return "红利弱周期（防御型）", "经济偏弱或市场退潮时常充当避风港，强市弹性相对温和。"
    if any(k in blob for k in ("半导体", "芯片", "算力", "AI", "人工智能", "新材", "电子化学", "靶材", "GPU", "云")):
        return "科技成长强周期", "受外部管制、产业资本开支与风险偏好影响大，波动显著高于大盘。"
    if any(k in blob for k in ("轨交", "高铁", "城轨", "机械", "制造", "高端装备", "设备", "有色", "钢铁", "化工", "地产", "光伏", "电池")):
        return "顺周期制造 / 订单驱动", "依赖财政投资、设备更新与招标周期，通常滞后于宏观拐点但业绩可验证。"
    if any(k in blob for k in ("外卖", "电商", "旅游", "酒店", "出行", "消费", "短视频", "平台", "手机")):
        return "消费 / 互联网平台周期", "受居民消费意愿、行业竞争格局与假期旺季节奏影响。"
    return "混合周期（常规跟踪）", "结合公司自身营收淡旺季与行业景气跟踪。"


def _route_high_precision_stratum(
    profile: dict,
    reg: str,
    reg_score: int,
    lvl_bias: str,
    pos_1y: float,
    sec_level: str,
    sec_status: str,
    season_note: str,
    blue_red: bool,
    warn_cnt: int,
    pe_bubble: bool,
    core_pe: float | None,
    severe_ann: bool,
    trade_score: int,
    policy_score: int,
    has_sell_sig: bool,
    has_buy_sig: bool,
    has_vix_buy: bool,
    has_st_flip_up: bool,
    has_wt_sell: bool,
    total_score: int,
) -> dict:
    """5-Axis High-Precision Stratified Strategy Router (S0–S9)."""
    t_code = str(profile.get("ownership_tier") or "T3")
    m_code = str(profile.get("model_code") or "M0")
    l_code = str(profile.get("leader_tier") or "L2")
    tier_tag = str(profile.get("tier_tag") or f"{t_code}×{m_code}×{l_code}")
    is_utility_soe = (t_code in ("T1", "T2") and m_code == "M1")
    is_trade_sensitive = m_code in ("M2", "M4", "M5")

    if m_code == "M1":
        if severe_ann:
            pol_status, pol_level = "政策逆风（重大公告）", "sell"
        elif policy_score > 0:
            pol_status, pol_level = "政策顺风（免疫贸易摩擦）", "buy"
        else:
            pol_status, pol_level = "政策中性（基本免疫关税）", "watch"
    else:
        if severe_ann or (trade_score < 0 and is_trade_sensitive) or (policy_score < 0 and trade_score < 0):
            pol_status = "贸易/政策逆风" if (trade_score < 0 and is_trade_sensitive) else "政策/公告逆风"
            pol_level = "sell"
        elif policy_score > 0 and trade_score >= 0:
            pol_status, pol_level = "政策顺风", "buy"
        else:
            pol_status, pol_level = "政策中性", "watch"

    cyc_flag = " · 旺季不旺" if "旺季不旺" in season_note else ""
    cyc_level = "sell" if sec_level == "sell" else ("buy" if sec_level == "buy" else "watch")
    if sec_level == "sell":
        cyc_label = f"板块退潮{cyc_flag}"
    elif sec_level == "buy":
        cyc_label = f"板块顺风{cyc_flag}"
    else:
        cyc_label = f"板块震荡{cyc_flag}"

    if blue_red:
        fin_label, fin_level = "红灯有雷", "sell"
    elif pe_bubble:
        fin_label, fin_level = f"黄灯泡沫(PE {core_pe:.0f}x)" if core_pe is not None else "黄灯估值偏高", "watch"
    elif warn_cnt > 0:
        fin_label, fin_level = f"黄灯观察({warn_cnt}项)", "watch"
    else:
        fin_label, fin_level = "绿灯扎实", "buy"

    axes = [
        {"axis": "公司属性", "value": f"{tier_tag} {profile.get('model_short','')}", "level": "buy" if (t_code in ("T1", "T2") or l_code == "L1") else ("sell" if t_code == "T4" else "watch")},
        {"axis": "市场强弱", "value": f"{reg} ({reg_score:+d}/7)", "level": "buy" if reg == "强市" else ("sell" if reg == "弱市" else "watch")},
        {"axis": "板块周期", "value": cyc_label, "level": cyc_level},
        {"axis": "财务状况", "value": fin_label, "level": fin_level},
        {"axis": "政策贸易", "value": pol_status, "level": pol_level},
    ]

    def _t4_cap(default_cap: str) -> str:
        return "≤ 5%（T4小微硬上限）" if t_code == "T4" else default_cap

    if t_code == "T4" and (blue_red or severe_ann or (warn_cnt >= 2 and pe_bubble)):
        return {
            "stratum_code": "S0",
            "stratum_name": "小微雷区一票否决",
            "stratum_tagline": "中小民企/ST边缘叠加红雷或重大风险，直接拉黑",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "一票否决 / 拉黑", "level": "danger", "position_cap": "0%（硬性清仓/禁入）",
            "calibrated_rules": {
                "position_cap": "0%（硬性禁入）",
                "core_weapon": "不适用任何抄底/突破信号（全部熔断）",
                "defense_rule": "任意反抽即减仓离场，严禁补仓摊低成本",
                "blue_strictness": "T4 最严一票否决口径",
            },
            "action_empty": "T4 中小风险标的叠加财务红雷/重大利空，直接拉黑，禁止任何试错买入。",
            "action_hold": "借盘中或次日反抽优先清仓撤退，严禁幻想翻倍死扛。",
            "upgrade_trigger": "至少连续 2 份季报消除全部红雷且撤除重大风险公告（否则维持拉黑）。",
            "downgrade_trigger": "已处于最低风控档，继续破位或退市预警则无条件清仓。",
        }

    if blue_red and (reg == "弱市" or sec_level == "sell" or pol_level == "sell" or lvl_bias == "sell" or has_sell_sig):
        return {
            "stratum_code": "S1",
            "stratum_name": "蓝军红雷逆风禁入",
            "stratum_tagline": "财报红雷叠加宏观/板块/政策/位置逆风，严禁左侧接飞刀",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "高危回避 / 禁入", "level": "danger", "position_cap": "0%（观望回避）",
            "calibrated_rules": {
                "position_cap": "0%（观望回避）",
                "core_weapon": "蓝军红雷熔断：屏蔽所有低吸与突破买点",
                "defense_rule": "持仓借反抽压力区或破 MA10/MA20 坚决减仓",
                "blue_strictness": "红雷强制熔断（不因央地背景豁免现金流与估值泡沫）",
            },
            "action_empty": "蓝军亮红灯且至少一项宏观/板块/政策/位置逆风，管住手坚决不接飞刀。",
            "action_hold": "优先借反抽逢高减仓甚至清仓，绝不把有暗雷标的当价值股死扛。",
            "upgrade_trigger": "新财报消除红雷，或宏观转平稳/强市且板块止跌企稳时方可降格为轻仓观察。",
            "downgrade_trigger": "收盘跌破20日生命线或再发减持/立案/业绩变脸公告，立刻清仓。",
        }

    if blue_red:
        return {
            "stratum_code": "S2",
            "stratum_name": "红雷顺风极轻仓博弈",
            "stratum_tagline": "有财务红雷但短期资金/环境尚可，只准快进快出",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "极轻仓短线（蓝军降级）", "level": "sell", "position_cap": _t4_cap("≤ 5%~10%（快进快出）"),
            "calibrated_rules": {
                "position_cap": _t4_cap("≤ 5%~10%"),
                "core_weapon": "仅看量能与短线动能，严禁按价值低吸加仓",
                "defense_rule": "硬止损收紧到 MA10 / 20日生命线，跌破即走",
                "blue_strictness": "红雷强降级：只赚情绪差价，不留过夜重仓",
            },
            "action_empty": "虽有短线资金支撑，但蓝军已亮红雷，仅适合极轻仓顺势快做、快进快出。",
            "action_hold": "不恋战不加仓，冲高缩量滞涨即分批兑现，收盘破 MA10/MA20 果断撤。",
            "upgrade_trigger": "后续季报净现比转正、剔除纸面收益后主业恢复扎实且消除红雷。",
            "downgrade_trigger": "宏观转弱、板块抽血退潮、或触发高位死叉/破 MA20，立刻升为 S1 清仓回避。",
        }

    if is_utility_soe and reg in ("弱市", "平稳"):
        if lvl_bias == "sell" or has_wt_sell or pos_1y >= 72:
            return {
                "stratum_code": "S3",
                "stratum_name": "弱市红利避风港（高位防波动）",
                "stratum_tagline": "央地重资产公用寡头，底仓可守、不盲目恐慌乱砍，高位适当做T降本",
                "policy_status": pol_status, "policy_level": pol_level,
                "axes": axes,
                "rating": "底仓防守 / 高抛降本", "level": "watch", "position_cap": "15%–20%（底仓不动）",
                "calibrated_rules": {
                    "position_cap": "15%–20%（底仓防守）",
                    "core_weapon": "重股息率/水位/枯丰水季与 MA60 支撑，屏蔽短线频繁砍仓",
                    "defense_rule": "偏高区可高抛 1/3 做差价降本，核心底仓守 60 日线与股息锚",
                    "blue_strictness": "T1/T2×M1 专属：低息长债现金流覆盖充足时免判红雷",
                },
                "action_empty": "避风港属性强但当前位置偏高，不追高，耐心等回踩 20 日/60 日均线分批低吸。",
                "action_hold": "不同于小票高位暴跌，核心红利底仓无需恐慌乱砍；可在阻力区高抛小部分做差价降本。",
                "upgrade_trigger": "回调至 1 年水位 ≤45% 或近 20 日跌回 MA20/MA60 下沿缩量企稳，升级为分批加仓。",
                "downgrade_trigger": "自由现金流显著恶化、分红大幅下调，或无理由放量有效跌破年线。",
            }
        return {
            "stratum_code": "S3",
            "stratum_name": "弱市红利避风港（低位配置）",
            "stratum_tagline": "弱市里的央地重资产现金奶牛，具备高股息防守与资金避险优势",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "避风港分批低吸", "level": "buy", "position_cap": "20%–25%（压舱石配置）",
            "calibrated_rules": {
                "position_cap": "20%–25%（分批建仓）",
                "core_weapon": "缩量回踩支撑低吸 + 股息率/自由现金流锚",
                "defense_rule": "长线以 60 日线及分红基本面为准，不被盘中毛刺洗下车",
                "blue_strictness": "T1/T2×M1 低息长债穿透豁免已生效",
            },
            "action_empty": "当前处弱市/平稳且位置不高，可作为组合压舱石分 2–3 批低吸配置。",
            "action_hold": "安心持有吃防御与分红，等反弹到 1 年高位区再考虑做小波段差价。",
            "upgrade_trigger": "已处于弱市优质配置档；若市场切入强市则适度调降比例、留出弹性给成长龙头。",
            "downgrade_trigger": "突发重大安全事故、电价/水电来水远低于预期或经营现金流转弱。",
        }

    if (
        reg == "弱市"
        and (l_code == "L1" or (t_code in ("T1", "T2") and l_code == "L2"))
        and (not pe_bubble)
        and sec_level != "sell"
        and pol_level != "sell"
        and (pos_1y <= 35 or has_vix_buy or (lvl_bias == "buy" and has_buy_sig))
    ):
        return {
            "stratum_code": "S4",
            "stratum_name": "弱市错杀寡头黄金坑",
            "stratum_tagline": "真绿灯好公司被弱市错杀至低位，结合恐慌止跌信号分批低吸",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "分批左侧低吸", "level": "buy", "position_cap": "15%–20%（分 2–3 批）",
            "calibrated_rules": {
                "position_cap": "15%–20%（严控单笔不梭哈）",
                "core_weapon": "Vix Fix 恐慌回落/收阳 + WT 低位金叉（回测弱市 20 日胜率约 55%）",
                "defense_rule": "分 2–3 批拉宽间距，跌破前低平台或蓝军转红立刻停手",
                "blue_strictness": "必须 0 红雷、无估值泡沫、无政策/板块强逆风",
            },
            "action_empty": "弱市里只有蓝军全绿的寡头/核心资产配得上左侧低吸；按支撑分批买，不一把打满。",
            "action_hold": "低位好资产不轻易割地板，等反弹至阻力区或触发高位死叉再分批兑现。",
            "upgrade_trigger": "大盘转入平稳/强市且收盘站稳 20 日线与 SuperTrend 线上方，升级为主升波段。",
            "downgrade_trigger": "板块转入抽血退潮、政策/贸易转逆风，或新财报出现红雷。",
        }

    if (reg == "弱市" and (lvl_bias == "sell" or has_wt_sell)) or (reg == "平稳" and has_wt_sell and lvl_bias == "sell"):
        return {
            "stratum_code": "S5",
            "stratum_name": "弱市高位防补跌防守",
            "stratum_tagline": "公司无红雷但弱市里涨幅偏高/触发高抛，严防强势股补跌",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "持仓防守 / 逢高减仓", "level": "sell", "position_cap": _t4_cap("≤ 10%~15%（不追高）"),
            "calibrated_rules": {
                "position_cap": _t4_cap("≤ 10%~15%" if reg == "弱市" else "50%~60% 底仓"),
                "core_weapon": "弱市用 WT 卖点躲跌（65.4%~80.8%）；平稳市仅减浮仓防踏空",
                "defense_rule": "弱市破 20 日线允许空仓避险；平稳市保留 5–6 成核心底仓守 60 日线",
                "blue_strictness": "蓝军绿灯保住底线，忌当天放天量追高",
            },
            "action_empty": "质地不差但高位接力性价比偏低，严禁放天量追高，等回踩支撑或出现低位企稳/翻多信号。",
            "action_hold": ("弱市借冲高阻力区先落袋 1/2，收盘破 20 日线可果断空仓防守。" if reg == "弱市" else "平稳市冲高滞涨先减浮仓锁定差价，保留 5–6 成底仓防震荡牛反复踏空。"),
            "upgrade_trigger": "回踩 20 日/60 日均线缩量止跌且 1 年水位回落至合理区，或大盘切换为强市。",
            "downgrade_trigger": "放量长阴有效跌破 20 日生命线且板块同步退潮，降仓至底仓或观望。",
        }

    if (m_code in ("M2", "M4") and (pol_level == "sell" or sec_level == "sell" or pe_bubble)) or (pe_bubble and reg == "弱市"):
        return {
            "stratum_code": "S6",
            "stratum_name": "政策/估值逆风降档防守",
            "stratum_tagline": "硬科技/高弹性资产遇贸易摩擦、板块抽血或高估值，严控仓位不接飞刀",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "控仓观望 / 不接飞刀", "level": "watch", "position_cap": _t4_cap("≤ 10%（等逆风出清）"),
            "calibrated_rules": {
                "position_cap": _t4_cap("≤ 10%"),
                "core_weapon": "屏蔽一切追高突破，只等逆风缓和+缩量止跌右侧信号",
                "defense_rule": "估值偏高叠加逆风时，破 MA20 与 SuperTrend 必须减仓",
                "blue_strictness": "高估值/贸易敏感标的严守安全边际，不因好故事提前抄底",
            },
            "action_empty": "外部贸易/政策或高估值正压制弹性，先管住手多看少动，等板块止跌出清再上车。",
            "action_hold": "控制好仓位上限，逢反抽压力位降成本，严防利空情绪连续杀估值。",
            "upgrade_trigger": "贸易/政策消息转暖、板块ETF重回常规震荡或主线领涨，且真实主业 PE 回落到合理区。",
            "downgrade_trigger": "再发业绩低于预期/减持公告，或出现财务红雷，直接升入 S1 禁入。",
        }

    if (
        (reg == "强市" and sec_level != "sell" and pol_level != "sell" and (not pe_bubble))
        or (reg == "平稳" and has_st_flip_up and sec_level != "sell" and pol_level != "sell" and (not pe_bubble))
    ):
        return {
            "stratum_code": "S7",
            "stratum_name": "强市顺风龙头主升锁利",
            "stratum_tagline": "大盘顺风+蓝军绿灯+趋势向上，屏蔽高位死叉防卖飞、交由移动线锁利",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "积极分批配置 / 锁利", "level": "buy", "position_cap": _t4_cap("20%–30%（分批建仓）"),
            "calibrated_rules": {
                "position_cap": _t4_cap("20%–30%"),
                "core_weapon": "三大全天候武器（ST翻多/低位回踩/温和突破），全环境屏蔽天量追高，强市屏蔽 WT 高位死叉防卖飞",
                "defense_rule": "强市不轻易砍空仓：短线回踩破 SuperTrend 仅减浮仓，保留 5–7 成底仓守 20/60 日结构线",
                "blue_strictness": "0 红雷且无明显泡沫，可享受趋势溢价",
            },
            "action_empty": "顺风环境优先借 ST翻多 或缩量回踩分 2 批上车，严禁放天量破新高当天追涨。",
            "action_hold": "强市卖飞率高达 64%~73%，别因小波动砍空仓；跌破短线趋势只减浮仓，守住底仓吃主升。",
            "upgrade_trigger": "已处于进攻顺风档，保持趋势跟踪并动态上移止盈线。",
            "downgrade_trigger": "大盘退回平稳/弱市、放巨量长上影滞涨或板块转入抽血退潮，切为防守锁定利润。",
        }

    if m_code == "M5":
        return {
            "stratum_code": "S8",
            "stratum_name": "强周期景气节奏博弈",
            "stratum_tagline": "资源化工强周期股，重库存/收现比与产品价格拐点，谨防顶点低PE陷阱",
            "policy_status": pol_status, "policy_level": pol_level,
            "axes": axes,
            "rating": "按景气节奏低吸高抛", "level": "watch", "position_cap": _t4_cap("≤ 15%（重节奏轻死拿）"),
            "calibrated_rules": {
                "position_cap": _t4_cap("≤ 15%"),
                "core_weapon": "紧盯库存强度、卖货收现比与化工品价格景气度，不追情绪顶",
                "defense_rule": "严守 20 日生命线，出现“旺季不旺”或库存激增立刻减仓",
                "blue_strictness": "M5 强周期口径：防扩产高峰与现金流背离",
            },
            "action_empty": "周期股忌追高、重赔率，等回调到支撑位且行业产品价格/板块企稳再小仓位试错。",
            "action_hold": "波段高抛低吸为主，勿把周期波动当成长期单边红利死拿。",
            "upgrade_trigger": "产品价格底部反转、板块转为主线领涨且宏观切入平稳/强市，升为顺风进攻。",
            "downgrade_trigger": "出现库存陡增而收现比下滑、或大盘转弱破 20 日线，降仓观望。",
        }

    return {
        "stratum_code": "S9",
        "stratum_name": "好公司震荡等待买点",
        "stratum_tagline": "公司底子过关但宏观/板块/短线量价还没凑齐高胜率买点，耐心等好价",
        "policy_status": pol_status, "policy_level": pol_level,
        "axes": axes,
        "rating": "好公司等回踩", "level": "watch", "position_cap": _t4_cap("≤ 15%~20%（等好价格）"),
        "calibrated_rules": {
            "position_cap": _t4_cap("≤ 15%~20%"),
            "core_weapon": "等三大核心信号（ST翻多 / WT低位金叉 / 低位企稳），严禁放天量追高",
            "defense_rule": "平稳市保留底仓守 60 日线防震荡上行踏空；弱市破 20 日线再降仓避险",
            "blue_strictness": "单季净现比偏低先标黄警等全年复核，不误杀好弹性股",
        },
        "action_empty": "好公司不等于今天就是好买点；耐心等缩量回踩支撑区或大盘/板块共振转强。",
        "action_hold": "无需恐慌乱砍，守住下方 20 日生命线拿稳；若冲高阻力区无量可先做小差价。",
        "upgrade_trigger": "回踩 1 年低位触发企稳低吸信号（S4），或大盘转强/SuperTrend 翻多（S7）。",
        "downgrade_trigger": "收盘跌破 20 日生命线且板块抽血退潮，或新财报爆出红雷（S1）。",
    }


def compute_integrated_stock_decision(
    mkt: str,
    sym: str,
    name: str,
    bars_asc: list[dict],
    macro_regime: dict,
    deep_diag: dict,
    short_res: dict,
    mid_res: dict,
    long_res: dict,
    fin_diag: dict | None,
    peer_panel: dict | None = None,
    sector_matches: list[dict] | None = None,
    ann_alerts: list[str] | None = None,
    position: dict | None = None,
    root_dir: Path | None = None,
) -> dict:
    """5-step integrated single-stock decision:
    1. 7D Macro Regime -> 2. Stock Level & Regime-Gated TV Strategy ->
    3. Sector & Cyclicality -> 4. Blue-Team Guard -> 5. Core Risks & Actionable Plan.
    """
    if not bars_asc:
        return {"ok": False, "reason": "无日线数据"}

    closes = [float(b["close"]) for b in bars_asc if b.get("close") is not None and float(b["close"]) > 0]
    if not closes:
        return {"ok": False, "reason": "有效收盘价为空"}
    c_now = closes[-1]
    win250 = closes[-250:]
    pos_1y = round((c_now - min(win250)) / (max(win250) - min(win250)) * 100.0, 1) if max(win250) > min(win250) else 50.0
    pct_20d = round((c_now / closes[-21] - 1.0) * 100.0, 2) if len(closes) >= 21 and closes[-21] > 0 else None
    ma60 = sum(closes[-60:]) / 60.0 if len(closes) >= 60 else sum(closes) / len(closes)
    dist_ma60 = round((c_now / ma60 - 1.0) * 100.0, 2) if ma60 > 0 else 0.0

    reg = str((macro_regime or {}).get("regime") or "平稳")
    reg_score = int((macro_regime or {}).get("score") or 0)
    tv = (deep_diag or {}).get("tv_signals") or {}
    tvm = tv.get("metrics") or {}
    trigs = (deep_diag or {}).get("triggers") or {}
    total_score = int((deep_diag or {}).get("total_score") or 50)

    # Step 2: Stock level judgment relative to macro regime
    if reg == "弱市":
        if pos_1y <= 30 and (pct_20d is None or pct_20d <= 10):
            lvl_tag, lvl_bias = "弱市低位（具备防守性价比）", "buy"
        elif (pct_20d is not None and pct_20d >= 18) or dist_ma60 >= 12:
            lvl_tag, lvl_bias = "弱市偏高（警惕强势股补跌）", "sell"
        elif pos_1y >= 70:
            lvl_tag, lvl_bias = "弱市高位（谨慎追高）", "sell"
        else:
            lvl_tag, lvl_bias = "弱市中位（等待方向）", "watch"
    elif reg == "强市":
        if pos_1y <= 45:
            lvl_tag, lvl_bias = "强市低位（补涨/顺势观察）", "buy"
        elif dist_ma60 >= 25 or pos_1y >= 88:
            lvl_tag, lvl_bias = "强市加速高位（用移动线锁利）", "watch"
        else:
            lvl_tag, lvl_bias = "强市主升/中位（顺势持有）", "buy"
    else:
        if pos_1y <= 30:
            lvl_tag, lvl_bias = "平稳低位（区间下沿观察）", "buy"
        elif pos_1y >= 72 or (pct_20d is not None and pct_20d >= 22):
            lvl_tag, lvl_bias = "平稳偏高（箱体上沿防回吐）", "sell"
        else:
            lvl_tag, lvl_bias = "平稳中位（箱体震荡）", "watch"

    # Step 3: Standalone Company Profile + Sector strength & Cyclicality + seasonality
    sec_list = sector_matches or []
    sec_names = [str(x.get("name") or "") for x in sec_list]
    business = str((peer_panel or {}).get("business") or "")
    fkv_tmp = (fin_diag or {}).get("metrics") or {}
    ann_rev_tmp = _sf(fkv_tmp.get("ann_rev_yi"))
    profile = (fin_diag or {}).get("company_profile") if (fin_diag and fin_diag.get("company_profile") and fin_diag["company_profile"].get("tier_tag")) else classify_company_profile(mkt, sym, root_dir=root_dir, name=name, business=business, sector_names=sec_names, ann_rev_yi=ann_rev_tmp)
    if (profile.get("code") == "general" or not profile.get("tier_tag")) and (business or sec_names):
        profile = classify_company_profile(mkt, sym, root_dir=root_dir, name=name, business=business, sector_names=sec_names, ann_rev_yi=ann_rev_tmp)
    cycle_type = profile.get("cycle_type") or "混合周期（常规跟踪）"
    cycle_desc = profile.get("cycle_desc") or ""

    sec_p1_vals = [_sf(x.get("pct_1d")) for x in sec_list if _sf(x.get("pct_1d")) is not None]
    sec_p5_vals = [_sf(x.get("pct_5d")) for x in sec_list if _sf(x.get("pct_5d")) is not None]
    sec_avg1 = round(sum(sec_p1_vals) / len(sec_p1_vals), 2) if sec_p1_vals else None
    sec_avg5 = round(sum(sec_p5_vals) / len(sec_p5_vals), 2) if sec_p5_vals else None
    if any(x.get("stage_tag") == "抽血退潮" for x in sec_list) or (sec_avg5 is not None and sec_avg5 <= -4.0):
        sec_status, sec_level = "逆风（板块抽血退潮）", "sell"
    elif any(x.get("stage_tag") == "主线领涨" for x in sec_list) or (sec_avg5 is not None and sec_avg5 >= 2.5):
        sec_status, sec_level = "顺风（板块主线领涨）", "buy"
    elif sec_list:
        sec_status, sec_level = "中性（板块常规震荡）", "watch"
    else:
        sec_status, sec_level = "独立观察（暂无直配板块ETF）", "watch"

    lc_stage = ""
    if root_dir is not None:
        lc_doc = _safe_load_json(root_dir / "meta" / "long_cycle_latest.json", {})
        lc_stage = str((lc_doc.get("macro_cycle") or {}).get("cycle_stage") or "")
    season_note = str(((fin_diag or {}).get("seasonality") or {}).get("latest_note") or "")
    peers_non_self = [p for p in ((peer_panel or {}).get("peers") or []) if not p.get("is_self")]
    peer_brief = "、".join(
        f"{p.get('name')}({_sf(p.get('pct_1d')):+.2f}%)"
        for p in peers_non_self[:3]
        if _sf(p.get("pct_1d")) is not None
    )

    # Step 4: Blue-team guard (financials + announcements + valuation bubble)
    fd_ok = bool(fin_diag and fin_diag.get("ok"))
    red_cnt = int((fin_diag or {}).get("red_count") or 0) if fd_ok else 0
    warn_cnt = int((fin_diag or {}).get("warn_count") or 0) if fd_ok else 0
    fkv = (fin_diag or {}).get("metrics") or {}
    core_pe = _sf(fkv.get("core_pe"))
    paper_ratio = _sf(fkv.get("paper_ratio"))
    rec_pct = _sf(fkv.get("rec_asset_pct"))
    ann_list = [str(a) for a in (ann_alerts or []) if a]
    severe_ann = any(any(w in a for w in ("立案", "退市", "造假", "违约", "ST", "警示", "亏损", "暴雷")) for a in ann_list)
    pe_bubble = bool((core_pe is not None and core_pe >= 60) or (paper_ratio is not None and paper_ratio >= 20 and core_pe is not None and core_pe >= 50))
    blue_red = bool(red_cnt > 0 or severe_ann)
    blue_status = "红灯（有暗雷/熔断）" if blue_red else ("黄灯（有待观察项）" if (warn_cnt > 0 or pe_bubble or (rec_pct is not None and rec_pct >= 30)) else "绿灯（财报扎实）")

    # Step 5: Assemble Core Risks & Deterministic Final Rating
    top_risks: list[dict] = []
    if blue_red:
        for rf in ((fin_diag or {}).get("red_flags") or []):
            if rf.get("status") == "红雷":
                top_risks.append({"level": "high", "tag": "蓝军红雷", "text": f"{rf.get('name')}（{rf.get('value')}）：{rf.get('detail')}"})
        if severe_ann:
            top_risks.append({"level": "high", "tag": "公告风险", "text": "；".join(ann_list[:2])})
    if pe_bubble:
        top_risks.append({"level": "high", "tag": "估值泡沫", "text": f"真实主业市盈率约 {core_pe:.1f} 倍" + (f"（纸面/金融收益占 {paper_ratio:.1f}%）" if paper_ratio is not None else "") + "，短期安全边际偏薄。"})
    if sec_level == "sell":
        top_risks.append({"level": "high", "tag": "板块退潮", "text": f"所属板块 {', '.join(sec_names[:2])} 处于抽血退潮阶段" + (f"（近5日均值 {sec_avg5:+.2f}%）" if sec_avg5 is not None else "") + "，忌逆势接飞刀。"})
    if reg == "弱市" and lvl_bias == "sell":
        top_risks.append({"level": "mid", "tag": "弱市补跌", "text": f"7维宏观处弱市，但该股近20日涨 {pct_20d:+.1f}%（距60日线 {dist_ma60:+.1f}%），谨防强势股补跌。"})
    dims_list = (macro_regime or {}).get("dims") or []
    trade_score = next((int(d.get("score") or 0) for d in dims_list if d.get("key") == "trade"), 0)
    policy_score = next((int(d.get("score") or 0) for d in dims_list if d.get("key") == "policy"), 0)
    if trade_score < 0 and profile.get("model_code") in ("M2", "M4"):
        top_risks.append({"level": "mid", "tag": "外部摩擦", "text": "当前贸易/芯片管制消息偏紧，科技成长估值承压。"})
    if rec_pct is not None and rec_pct >= 30:
        scr = _sf(fkv.get("sales_cash_ratio"))
        if profile.get("code") == "mfg_order" and scr is not None and scr >= 90:
            top_risks.append({"level": "watch", "tag": "大客户账期", "text": f"应收占比 {rec_pct:.1f}% 属高端制造大客户账期常态（当前收现比 {scr:.1f}% 回款尚稳），季报持续跟踪即可。"})
        else:
            top_risks.append({"level": "watch", "tag": "应收暗哨", "text": f"应收账款占总资产达 {rec_pct:.1f}%，中长线每份季报须盯回款。"})
    if "旺季不旺" in season_note:
        top_risks.append({"level": "watch", "tag": "淡旺季预警", "text": season_note})
    if any(s.get("bias") == "sell" for s in (tv.get("active_signals") or [])):
        top_risks.append({"level": "mid", "tag": "动能预警", "text": "当前环境触发高位死叉/破防守线信号，注意获利回吐。"})
    if not top_risks:
        top_risks.append({"level": "watch", "tag": "常规跟踪", "text": f"宏观处{reg}（{reg_score:+d}/7），重点盯紧成交量与下方20日防守线。"})

    # Final rating driven by 5-Axis High-Precision Stratified Strategy Router (S0–S9)
    act_sigs = tv.get("active_signals") or []
    has_sell_sig = any(s.get("bias") == "sell" for s in act_sigs)
    has_buy_sig = any(s.get("bias") == "buy" for s in act_sigs)
    has_vix_buy = any("VIX" in str(s.get("code") or "").upper() or "恐慌" in str(s.get("name") or "") for s in act_sigs if s.get("bias") == "buy")
    has_st_flip_up = any("ST_FLIP_UP" in str(s.get("code") or "").upper() or "翻多" in str(s.get("name") or "") for s in act_sigs if s.get("bias") == "buy")
    has_wt_sell = any("WT_SELL" in str(s.get("code") or "").upper() or "死叉" in str(s.get("name") or "") for s in act_sigs if s.get("bias") == "sell")
    strat = _route_high_precision_stratum(
        profile=profile,
        reg=reg,
        reg_score=reg_score,
        lvl_bias=lvl_bias,
        pos_1y=pos_1y,
        sec_level=sec_level,
        sec_status=sec_status,
        season_note=season_note,
        blue_red=blue_red,
        warn_cnt=warn_cnt,
        pe_bubble=pe_bubble,
        core_pe=core_pe,
        severe_ann=severe_ann,
        trade_score=trade_score,
        policy_score=policy_score,
        has_sell_sig=has_sell_sig,
        has_buy_sig=has_buy_sig,
        has_vix_buy=has_vix_buy,
        has_st_flip_up=has_st_flip_up,
        has_wt_sell=has_wt_sell,
        total_score=total_score,
    )
    final_rating = strat["rating"]
    final_level = strat["level"]
    pos_cap = strat["position_cap"]
    action_empty = strat["action_empty"]
    action_hold = strat["action_hold"]

    # Integrate actual user position P&L note if present
    if position and position.get("cost_price"):
        pnl_pct = _sf(position.get("pnl_pct"))
        cur = str(position.get("currency") or "")
        pnl_str = f"当前浮盈 {pnl_pct:+.2f}%" if pnl_pct is not None else "已录成本"
        action_hold = f"【您的持仓：成本 {cur}{position.get('cost_price')} · {pnl_str}】" + action_hold

    return {
        "ok": True,
        "company_profile": profile,
        "stratified_strategy": strat,
        "final_rating": final_rating,
        "final_level": final_level,
        "position_cap": pos_cap,
        "step1_macro": {
            "regime": reg,
            "level": (macro_regime or {}).get("level", "mid"),
            "score": reg_score,
            "summary": (macro_regime or {}).get("summary", ""),
            "desc": (macro_regime or {}).get("desc", ""),
            "dims": (macro_regime or {}).get("dims") or [],
        },
        "step2_level_strategy": {
            "level_tag": lvl_tag,
            "level_bias": lvl_bias,
            "pos_1y_pct": pos_1y,
            "pct_20d": pct_20d,
            "dist_ma60": dist_ma60,
            "score_100": total_score,
            "st_dir": tvm.get("st_dir"),
            "st_line": tvm.get("st_line"),
            "sqz_state": tvm.get("sqz_state"),
            "active_signals": tv.get("active_signals") or [],
            "muted_signals": tv.get("muted_signals") or [],
        },
        "step3_sector_cycle": {
            "sector_status": sec_status,
            "sector_level": sec_level,
            "matched_sectors": [
                {"name": x.get("name"), "pct_1d": x.get("pct_1d"), "pct_5d": x.get("pct_5d"), "stage_tag": x.get("stage_tag")}
                for x in sec_list[:3]
            ],
            "cycle_type": cycle_type,
            "cycle_desc": cycle_desc,
            "profile_label": profile.get("label"),
            "fin_focus": profile.get("fin_focus"),
            "macro_cycle_stage": lc_stage,
            "seasonality_note": season_note,
            "peer_brief": peer_brief,
        },
        "step4_blue_guard": {
            "status": blue_status,
            "downgraded": blue_red,
            "red_count": red_cnt,
            "warn_count": warn_cnt,
            "core_pe": core_pe,
            "paper_ratio": paper_ratio,
            "rec_asset_pct": rec_pct,
            "fin_verdict": (fin_diag or {}).get("verdict") if fd_ok else "暂无本地财报",
            "profile_rule_note": profile.get("blue_rule_note"),
            "ann_count": len(ann_list),
        },
        "step5_final": {
            "rating": final_rating,
            "level": final_level,
            "position_cap": pos_cap,
            "top_risks": top_risks[:4],
            "action_empty": action_empty,
            "action_hold": action_hold,
            "levels": {
                "close_now": round(c_now, 3),
                "ma5_warn": trigs.get("ma5_price"),
                "ma10_warn": trigs.get("ma10_price"),
                "macd_flip": trigs.get("macd_crit_price"),
                "ma20_defense": trigs.get("ma20_price"),
                "supertrend_line": tvm.get("st_line"),
                "supertrend_dir": tvm.get("st_dir"),
            },
        },
    }
