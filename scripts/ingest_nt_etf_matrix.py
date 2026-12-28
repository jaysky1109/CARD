#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""National Team Follow-up: 5-Category ETF 1-Month Trend & Flow Proxy Monitor.

Computes for 20 core ETFs grouped into 5 classes (with 65d history stored in CN_ETF):
  - Daily & 20-trading-day (~1 month) return % (1d / 5d / 15d / 20d)
  - Turnover-weighted CLV signed flow proxy (亿元): turnover * ((C-L)-(H-C))/(H-L)
  - 20-day (~1 month) daily cumulative flow trend curve per group AND for total equity ETFs
  - Front-loaded executive synthesis detecting divergence (e.g. 大盘流入 / 中小流出 / 总量仍流出)
  - Side-by-side official 300ETF (CR4) scale change from 300ETF占比_日频序列.csv

Honest口径: intraday/daily CLV flow is a proxy (≠ confirmed net subscription or National Team实锤).
"""
from __future__ import annotations

import csv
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
OUT_JSON = ROOT / "meta" / "nt_etf_matrix.json"
CR4_CSV = ROOT / "news" / "evidence" / "signals" / "300ETF占比_日频序列.csv"
PAUSE_ALL = ROOT / "meta" / "_locks" / "PAUSE_ALL"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

GROUP_ORDER = ["大盘核心", "中小微盘", "双创与港股科技", "央企与红利防守", "避险资产"]
EQUITY_GROUPS = {"大盘核心", "中小微盘", "双创与港股科技", "央企与红利防守"}

ETF_LIST = [
    ("510300", "沪深300ETF华泰", "大盘核心"),
    ("510310", "沪深300ETF易方达", "大盘核心"),
    ("510330", "沪深300ETF华夏", "大盘核心"),
    ("159919", "沪深300ETF嘉实", "大盘核心"),
    ("510050", "上证50ETF华夏", "大盘核心"),
    ("510180", "上证180ETF华安", "大盘核心"),
    ("510500", "中证500ETF南方", "中小微盘"),
    ("512500", "中证500ETF华夏", "中小微盘"),
    ("512100", "中证1000ETF南方", "中小微盘"),
    ("159845", "中证1000ETF华夏", "中小微盘"),
    ("560010", "中证1000ETF广发", "中小微盘"),
    ("563300", "中证2000ETF华泰", "中小微盘"),
    ("588000", "科创50ETF华夏", "双创与港股科技"),
    ("588080", "科创50ETF易方达", "双创与港股科技"),
    ("159915", "创业板ETF易方达", "双创与港股科技"),
    ("513180", "恒生科技ETF华夏", "双创与港股科技"),
    ("159959", "央企ETF银华", "央企与红利防守"),
    ("512890", "红利低波ETF华泰", "央企与红利防守"),
    ("511090", "30年国债ETF鹏扬", "避险资产"),
    ("518880", "黄金ETF华安", "避险资产"),
]


def _alarm(signum, frame):
    raise TimeoutError("ingest_nt_etf_matrix exceeded 90s deadline")


def _f(v) -> float | None:
    try:
        return round(float(v), 4)
    except Exception:
        return None


def _upsert_bars(rows: list[tuple]) -> None:
    if not rows:
        return
    for attempt in range(5):
        con = None
        try:
            con = sqlite3.connect(DB, timeout=60)
            con.execute("PRAGMA journal_mode=WAL;")
            con.execute("PRAGMA busy_timeout=60000;")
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


def _load_cr4_official_delta() -> dict:
    if not CR4_CSV.exists():
        return {}
    try:
        with CR4_CSV.open("r", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        if len(rows) < 2:
            return {}
        last = rows[-1]
        base = rows[-22] if len(rows) >= 22 else rows[0]
        a_last = float(last["分子亿元"])
        a_base = float(base["分子亿元"])
        r_last = float(last["占比%"])
        r_base = float(base["占比%"])
        return {
            "date": last["日期"],
            "base_date": base["日期"],
            "aum_yi": round(a_last, 2),
            "delta_yi": round(a_last - a_base, 2),
            "ratio_pct": round(r_last, 4),
            "delta_ratio_pct": round(r_last - r_base, 4),
            "note": "官方份额实测（沪市周频/深市日频，仅覆盖沪深300头部4只）",
        }
    except Exception:
        return {}


def _elapsed_trading_minutes(now: datetime) -> int:
    """Elapsed A-share trading minutes (0..240) for intraday volume projection."""
    hm = now.hour * 60 + now.minute
    if hm < 9 * 60 + 30:
        return 0
    if hm <= 11 * 60 + 30:
        return max(15, hm - (9 * 60 + 30))
    if hm < 13 * 60:
        return 120
    if hm <= 15 * 60:
        return min(240, 120 + (hm - 13 * 60))
    return 240


def main() -> int:
    if PAUSE_FLAG.exists() if False else PAUSE_ALL.exists():
        print("PAUSED_ALL: skipping ingest_nt_etf_matrix")
        return 0
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm)
        signal.alarm(90)

    now = datetime.now(CST)
    today_str = now.strftime("%Y-%m-%d")
    elapsed_min = _elapsed_trading_minutes(now)

    items = []
    db_rows = []
    per_date_flow: dict[str, dict[str, float]] = {}  # group -> {date: flow_yi}
    per_date_amt: dict[str, dict[str, float]] = {}   # group -> {date: amt_yi}
    per_date_ret: dict[str, dict[str, list[float]]] = {}  # group -> {date: [norm_closes]}

    for code, name, grp in ETF_LIST:
        prefix = "sh" if code.startswith(("5", "6")) else "sz"
        sym = f"{prefix}{code}"
        url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={sym},day,,,65,qfq"
        try:
            req = Request(url, headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"})
            with urlopen(req, timeout=10) as r:
                obj = json.loads(r.read().decode("utf-8", "replace"))
            node = ((obj.get("data") or {}).get(sym)) or {}
            bars = node.get("qfqday") or node.get("day") or []
            if len(bars) < 2:
                continue
            closes = [float(b[2]) for b in bars]
            highs = [float(b[3]) for b in bars]
            lows = [float(b[4]) for b in bars]
            vols = [float(b[5]) if len(b) >= 6 else 0.0 for b in bars]
            dates = [str(b[0])[:10] for b in bars]
            # Tencent ETF volume is in lots (100 shares): turnover in 亿元 = vol * 100 * close / 1e8
            amts_yi = [v * 100.0 * c / 1e8 for v, c in zip(vols, closes)]

            flows_yi = []
            for i in range(len(bars)):
                if i < len(bars) and highs[i] > lows[i]:
                    clv = ((closes[i] - lows[i]) - (highs[i] - closes[i])) / (highs[i] - lows[i])
                elif i > 0:
                    clv = 1.0 if closes[i] > closes[i - 1] else (-1.0 if closes[i] < closes[i - 1] else 0.0)
                else:
                    clv = 0.0
                fl = amts_yi[i] * clv
                flows_yi.append(fl)
                d = dates[i]
                per_date_flow.setdefault(grp, {})[d] = per_date_flow.get(grp, {}).get(d, 0.0) + fl
                per_date_amt.setdefault(grp, {})[d] = per_date_amt.get(grp, {}).get(d, 0.0) + amts_yi[i]

            for b in bars:
                if len(b) >= 6:
                    db_rows.append(("CN_ETF", code, str(b[0])[:10], _f(b[1]), _f(b[3]), _f(b[4]), _f(b[2]), _f(b[5]), None, _f(b[2]), "tencent.etf"))

            # Store normalized 20d price index base 100
            win_idx = max(0, len(bars) - 21)
            base_c = closes[win_idx] or 1.0
            for i in range(win_idx, len(bars)):
                per_date_ret.setdefault(grp, {}).setdefault(dates[i], []).append(closes[i] / base_c * 100.0)

            last_c = closes[-1]
            pct_1d = round((last_c - closes[-2]) / closes[-2] * 100, 2) if closes[-2] else 0.0
            pct_5d = round((last_c - closes[-6]) / closes[-6] * 100, 2) if len(closes) >= 6 and closes[-6] else None
            pct_20d = round((last_c - closes[-21]) / closes[-21] * 100, 2) if len(closes) >= 21 and closes[-21] else None
            amt_avg20 = (sum(amts_yi[-21:-1]) / 20.0) if len(amts_yi) >= 21 else 0.0
            amt_avg60 = (sum(amts_yi[-61:-1]) / min(60, len(amts_yi) - 1)) if len(amts_yi) >= 25 else 0.0
            # Intraday time-pacing projection (avoids under-reporting morning volume vs full-day average)
            is_intraday = (dates[-1] == today_str and 0 < elapsed_min < 240)
            proj_factor = (240.0 / elapsed_min) if is_intraday else 1.0
            amt_eff = amts_yi[-1] * proj_factor
            vol_ratio = round(amt_eff / amt_avg20, 2) if amt_avg20 > 0 else None
            vol_ratio_60 = round(amt_eff / amt_avg60, 2) if amt_avg60 > 0 else None
            dual_surge = bool(vol_ratio is not None and vol_ratio_60 is not None and vol_ratio >= 1.35 and vol_ratio_60 >= 1.35)
            flow_1d = round(flows_yi[-1], 2)
            flow_5d = round(sum(flows_yi[-5:]), 2)
            flow_20d = round(sum(flows_yi[-20:]), 2)

            items.append({
                "market": "CN_ETF",
                "symbol": code,
                "name": name,
                "layer": grp,
                "date": dates[-1],
                "bars_count": len(bars),
                "close": round(last_c, 3),
                "pct_1d": pct_1d,
                "pct_5d": pct_5d,
                "pct_20d": pct_20d,
                "vol_ratio_20d": vol_ratio,
                "vol_ratio_60d": vol_ratio_60,
                "dual_surge": dual_surge,
                "amt_1d_yi": round(amts_yi[-1], 2),
                "flow_1d_yi": flow_1d,
                "flow_5d_yi": flow_5d,
                "flow_20d_yi": flow_20d,
                "is_spike": bool(dual_surge or (vol_ratio is not None and vol_ratio >= 1.5)),
                "spark": [round(x, 3) for x in closes[-20:]],
            })
        except Exception as e:
            print(f"[etf warn] {code} {name}: {e}")

    _upsert_bars(db_rows)

    # Build 5-category 20-day (~1 month) summaries & trend curves
    groups = []
    eq_dates_set: set[str] = set()
    for gname in GROUP_ORDER:
        gitems = [x for x in items if x["layer"] == gname]
        if not gitems:
            continue
        fmap = per_date_flow.get(gname, {})
        amap = per_date_amt.get(gname, {})
        rmap = per_date_ret.get(gname, {})
        all_d60 = sorted(fmap.keys())[-61:]
        all_d = all_d60[-21:]  # ~1 month trading days
        if gname in EQUITY_GROUPS:
            eq_dates_set.update(all_d)

        # Cumulative 20d flow curve (亿元)
        cum = 0.0
        cum_series = []
        price_series = []
        for d in all_d:
            cum += fmap.get(d, 0.0)
            cum_series.append({"d": d, "v": round(cum, 2), "daily": round(fmap.get(d, 0.0), 2)})
            if d in rmap and rmap[d]:
                price_series.append({"d": d, "v": round(sum(rmap[d]) / len(rmap[d]), 2)})

        tot_flow_1d = round(sum(x["flow_1d_yi"] for x in gitems), 2)
        tot_flow_5d = round(sum(x["flow_5d_yi"] for x in gitems), 2)
        tot_flow_20d = round(sum(x["flow_20d_yi"] for x in gitems), 2)
        tot_amt_1d = round(sum(x["amt_1d_yi"] for x in gitems), 2)
        avg_1d = round(sum(x["pct_1d"] for x in gitems) / len(gitems), 2)
        p5s = [x["pct_5d"] for x in gitems if x["pct_5d"] is not None]
        avg_5d = round(sum(p5s) / len(p5s), 2) if p5s else None
        p20s = [x["pct_20d"] for x in gitems if x["pct_20d"] is not None]
        avg_20d = round(sum(p20s) / len(p20s), 2) if p20s else None
        last_amt_20_avg = sum(amap.get(d, 0.0) for d in all_d[:-1]) / max(1, len(all_d) - 1)
        last_amt_60_avg = sum(amap.get(d, 0.0) for d in all_d60[:-1]) / max(1, len(all_d60) - 1)
        is_grp_intraday = (gitems[0]["date"] == today_str and 0 < elapsed_min < 240)
        grp_proj = tot_amt_1d * ((240.0 / elapsed_min) if is_grp_intraday else 1.0)
        grp_vol_ratio = round(grp_proj / last_amt_20_avg, 2) if last_amt_20_avg > 0 else None
        grp_vol_ratio_60 = round(grp_proj / last_amt_60_avg, 2) if last_amt_60_avg > 0 else None
        grp_dual_surge = bool(grp_vol_ratio is not None and grp_vol_ratio_60 is not None and grp_vol_ratio >= 1.35 and grp_vol_ratio_60 >= 1.35)

        # FtShare_fincase-inspired price/flow divergence signal (20d window)
        div_label = "中性拉锯"
        div_level = "mid"
        if avg_20d is not None:
            if avg_20d <= -1.0 and tot_flow_20d >= 10:
                div_label, div_level = "逆势承接(背离)", "buy"
            elif avg_20d >= 1.0 and tot_flow_20d <= -10:
                div_label, div_level = "逢高兑现(背离)", "sell"
            elif avg_20d >= 1.0 and tot_flow_20d >= 10:
                div_label, div_level = "同向共振流入", "buy"
            elif avg_20d <= -1.0 and tot_flow_20d <= -10:
                div_label, div_level = "弱势共振流出", "sell"

        # Per-category conclusion sentence
        if tot_flow_20d >= 20:
            flow_tag, flow_level = "近1月偏流入", "buy"
            concl = f"近1月净流入约 +{tot_flow_20d:.1f} 亿（涨跌 {avg_20d:+.2f}%），承接较强"
        elif tot_flow_20d <= -20:
            flow_tag, flow_level = "近1月偏流出", "sell"
            concl = f"近1月净流出约 {tot_flow_20d:.1f} 亿（涨跌 {avg_20d:+.2f}%），资金偏谨慎"
        else:
            flow_tag, flow_level = "近1月震荡", "mid"
            concl = f"近1月净流向 {tot_flow_20d:+.1f} 亿（涨跌 {avg_20d:+.2f}%），资金拉锯"
        if tot_flow_1d >= 5:
            concl += f"；当日偏流入 +{tot_flow_1d:.1f} 亿"
        elif tot_flow_1d <= -5:
            concl += f"；当日偏流出 {tot_flow_1d:.1f} 亿"
        if grp_dual_surge:
            concl += " · 20/60日双基准放量"

        groups.append({
            "name": gname,
            "is_equity": gname in EQUITY_GROUPS,
            "count": len(gitems),
            "pct_1d": avg_1d,
            "pct_5d": avg_5d,
            "pct_20d": avg_20d,
            "amt_1d_yi": tot_amt_1d,
            "flow_1d_yi": tot_flow_1d,
            "flow_5d_yi": tot_flow_5d,
            "flow_20d_yi": tot_flow_20d,
            "vol_ratio_20d": grp_vol_ratio,
            "vol_ratio_60d": grp_vol_ratio_60,
            "dual_surge": grp_dual_surge,
            "div_label": div_label,
            "div_level": div_level,
            "flow_label": flow_tag,
            "flow_level": flow_level,
            "conclusion": concl,
            "cum_series": cum_series,
            "price_series": price_series,
            "date": gitems[0]["date"],
        })

    # Total Equity ETF cumulative 1-month flow series (excluding 避险资产)
    eq_dates = sorted(eq_dates_set)[-21:]
    eq_cum = 0.0
    total_series = []
    for d in eq_dates:
        day_sum = sum(per_date_flow.get(g, {}).get(d, 0.0) for g in EQUITY_GROUPS)
        eq_cum += day_sum
        total_series.append({"d": d, "v": round(eq_cum, 2), "daily": round(day_sum, 2)})

    eq_groups = [g for g in groups if g["is_equity"]]
    tot_eq_1d = round(sum(g["flow_1d_yi"] for g in eq_groups), 2)
    tot_eq_20d = round(sum(g["flow_20d_yi"] for g in eq_groups), 2)
    in_g = [g["name"] for g in eq_groups if g["flow_20d_yi"] > 5]
    out_g = [g["name"] for g in eq_groups if g["flow_20d_yi"] < -5]

    # Front-loaded executive synthesis detecting divergence!
    if in_g and out_g:
        if tot_eq_20d < 0:
            total_verdict = f"结构分化·总量仍偏流出（{tot_eq_20d:+.1f} 亿）"
            total_summary = f"{'/'.join(in_g)}呈现流入，但{'/'.join(out_g)}流出更多，权益ETF近1月合计仍净流出 {tot_eq_20d:.1f} 亿元（当日 {tot_eq_1d:+.1f} 亿）。"
        else:
            total_verdict = f"结构分化·总量偏流入（{tot_eq_20d:+.1f} 亿）"
            total_summary = f"{'/'.join(in_g)}流入占优，对冲了{'/'.join(out_g)}流出，权益ETF近1月合计净流入 +{tot_eq_20d:.1f} 亿元（当日 {tot_eq_1d:+.1f} 亿）。"
        total_level = "sell" if tot_eq_20d < 0 else "buy"
    elif in_g:
        total_verdict = f"多类共振偏流入（{tot_eq_20d:+.1f} 亿）"
        total_summary = f"近1月权益ETF主要类别整体偏流入（+{tot_eq_20d:.1f} 亿，当日 {tot_eq_1d:+.1f} 亿），托底/配置信号偏积极。"
        total_level = "buy"
    elif out_g:
        total_verdict = f"整体偏流出（{tot_eq_20d:+.1f} 亿）"
        total_summary = f"近1月权益ETF主要类别整体偏流出（{tot_eq_20d:.1f} 亿，当日 {tot_eq_1d:+.1f} 亿），资金风险偏好偏低。"
        total_level = "sell"
    else:
        total_verdict = f"整体拉锯均衡（{tot_eq_20d:+.1f} 亿）"
        total_summary = f"近1月权益ETF净流向基本持平（{tot_eq_20d:+.1f} 亿，当日 {tot_eq_1d:+.1f} 亿），无明显单边倾斜。"
        total_level = "mid"

    # Restrained 0-100 Broad-Index Activity Radar + Today's Main Attack Share
    eq_items = [x for x in items if x["layer"] in EQUITY_GROUPS]
    tot_eq_amt_1d = sum(x["amt_1d_yi"] for x in eq_items) or 1.0
    amt_share = [
        {"name": g["name"], "amt_yi": g["amt_1d_yi"], "share_pct": round(g["amt_1d_yi"] / tot_eq_amt_1d * 100, 1)}
        for g in sorted(eq_groups, key=lambda z: z["amt_1d_yi"], reverse=True)
    ]
    breadth = sum(1 for x in eq_items if x.get("vol_ratio_20d") and x["vol_ratio_20d"] >= 1.25) / max(1, len(eq_items))
    dual_share = sum(1 for x in eq_items if x.get("dual_surge")) / max(1, len(eq_items))
    vrs = [x["vol_ratio_20d"] for x in eq_items if x.get("vol_ratio_20d")]
    avg_vr = sum(vrs) / len(vrs) if vrs else 1.0
    vol_boost = max(0.0, min(1.0, (avg_vr - 0.85) / 1.15))
    inflow_boost = max(0.0, min(1.0, tot_eq_1d / 80.0)) if tot_eq_1d > 0 else 0.0
    radar_score = int(round(100 * (0.35 * breadth + 0.25 * dual_share + 0.25 * vol_boost + 0.15 * inflow_boost)))
    radar_label = "显著异动" if radar_score >= 75 else ("活跃介入" if radar_score >= 50 else ("温和波动" if radar_score >= 25 else "成交平淡"))

    cr4 = _load_cr4_official_delta()
    out = {
        "updated_at": now.isoformat(timespec="seconds"),
        "intraday_paced": bool(0 < elapsed_min < 240),
        "elapsed_min": elapsed_min,
        "count": len(items),
        "groups_count": len(groups),
        "window_days": len(eq_dates),
        "radar_score": radar_score,
        "radar_label": radar_label,
        "amt_share": amt_share,
        "total_equity_flow_1d_yi": tot_eq_1d,
        "total_equity_flow_20d_yi": tot_eq_20d,
        "total_verdict": total_verdict,
        "total_summary": total_summary,
        "total_level": total_level,
        "total_series": total_series,
        "cr4_official": cr4,
        "resonance": total_verdict,
        "note": "金额为成交额×CLV估算资金流向代理（亿元）；盘中量比已按开盘分钟数折算全天；非交易所实际净申购/国家队实锤",
        "groups": groups,
        "items": items,
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"DONE nt_etf_matrix: {len(items)}/20 ETFs | {total_verdict} | 1d={tot_eq_1d}亿 20d={tot_eq_20d}亿")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
