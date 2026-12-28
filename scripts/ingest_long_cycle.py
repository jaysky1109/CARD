#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Long-term cycle, valuation & global anchor collector for fnOS NAS dashboard.

Produces meta/long_cycle_latest.json with 4 sections:
  1. macro_cycle      : PPI / CPI / PMI / M1-M2 scissors (24 months) + cycle stage verdict
  2. market_valuation : All-A PB & PE(TTM) history quantiles + Buffett Index (MktCap/GDP)
  3. global_anchors   : CN-US 10Y spread (24m), Copper/Gold ratio, DXY 1Y trend
  4. milestones       : Dynamic long-term verification checklist (incl. 2027 mid-year watch)

Fault-tolerant: each sub-block degrades gracefully to previous snapshot on failure.
Respects meta/_locks/PAUSE_ALL. 120s alarm timeout.
"""
from __future__ import annotations

import json
import math
import os
import re
import signal
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
META = ROOT / "meta"
OUT_FILE = META / "long_cycle_latest.json"
PAUSE_FLAG = META / "_locks" / "PAUSE_ALL"


def _alarm(signum, frame):
    raise TimeoutError("ingest_long_cycle exceeded 120s deadline")


def _now_iso() -> str:
    return datetime.now(CST).isoformat(timespec="seconds")


def _f(v, digits: int = 2) -> float | None:
    try:
        if v is None or v == "":
            return None
        x = float(v)
        if math.isnan(x) or math.isinf(x):
            return None
        return round(x, digits)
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


def _downsample(series: list[dict], max_pts: int = 48) -> list[dict]:
    if len(series) <= max_pts:
        return series
    step = (len(series) - 1) / (max_pts - 1)
    idxs = sorted({round(i * step) for i in range(max_pts)})
    return [series[i] for i in idxs]


def _read_prev() -> dict:
    try:
        if OUT_FILE.exists():
            return json.loads(OUT_FILE.read_text(encoding="utf-8"))
    except Exception:
        pass
    return {}


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _build_series_summary(rows: list[tuple[str, float]], digits: int = 2, keep: int = 24) -> dict | None:
    clean = [(d, _f(v, digits)) for d, v in rows if d and _f(v, digits) is not None]
    if not clean:
        return None
    clean.sort(key=lambda x: x[0])
    tail = clean[-keep:]
    latest_d, latest_v = tail[-1]
    prev_v = tail[-2][1] if len(tail) >= 2 else None
    v3_ago = tail[-4][1] if len(tail) >= 4 else None
    delta_3m = round(latest_v - v3_ago, digits) if (latest_v is not None and v3_ago is not None) else None
    return {
        "date": latest_d,
        "latest": latest_v,
        "prev": prev_v,
        "delta_3m": delta_3m,
        "series": [{"d": d, "v": v} for d, v in tail],
    }


def collect_macro_cycle(prev_doc: dict) -> dict:
    import akshare as ak

    prev_mc = prev_doc.get("macro_cycle") or {}
    out: dict = {
        "ppi": prev_mc.get("ppi"),
        "cpi": prev_mc.get("cpi"),
        "pmi": prev_mc.get("pmi"),
        "m1_m2": prev_mc.get("m1_m2"),
    }

    # 1. PPI YoY
    try:
        df = ak.macro_china_ppi()
        if df is not None and len(df):
            rows = [(_parse_cn_ym(r.get("月份")), r.get("当月同比增长")) for _, r in df.iterrows()]
            s = _build_series_summary(rows, digits=2, keep=24)
            if s:
                out["ppi"] = s
    except Exception as e:
        print(f"[warn] macro_china_ppi: {e}")

    # 2. CPI YoY
    try:
        df = ak.macro_china_cpi()
        if df is not None and len(df):
            rows = [(_parse_cn_ym(r.get("月份")), r.get("全国-同比增长")) for _, r in df.iterrows()]
            s = _build_series_summary(rows, digits=2, keep=24)
            if s:
                out["cpi"] = s
    except Exception as e:
        print(f"[warn] macro_china_cpi: {e}")

    # 3. PMI (Manufacturing + Services)
    try:
        df = ak.macro_china_pmi()
        if df is not None and len(df):
            mfg_rows = [(_parse_cn_ym(r.get("月份")), r.get("制造业-指数")) for _, r in df.iterrows()]
            svc_rows = [(_parse_cn_ym(r.get("月份")), r.get("非制造业-指数")) for _, r in df.iterrows()]
            sm = _build_series_summary(mfg_rows, digits=1, keep=24)
            ss = _build_series_summary(svc_rows, digits=1, keep=24)
            if sm:
                sm["svc_latest"] = ss["latest"] if ss else None
                out["pmi"] = sm
    except Exception as e:
        print(f"[warn] macro_china_pmi: {e}")

    # 4. M1 - M2 Scissors
    try:
        df = ak.macro_china_money_supply()
        if df is not None and len(df):
            pts = []
            for _, r in df.iterrows():
                ym = _parse_cn_ym(r.get("月份"))
                m1 = _f(r.get("货币(M1)-同比增长"), 2)
                m2 = _f(r.get("货币和准货币(M2)-同比增长"), 2)
                if ym and m1 is not None and m2 is not None:
                    pts.append((ym, m1, m2, round(m1 - m2, 2)))
            pts.sort(key=lambda x: x[0])
            tail = pts[-24:]
            if tail:
                last_ym, last_m1, last_m2, last_sc = tail[-1]
                prev_sc = tail[-2][3] if len(tail) >= 2 else None
                sc_3m = tail[-4][3] if len(tail) >= 4 else None
                out["m1_m2"] = {
                    "date": last_ym,
                    "m1": last_m1,
                    "m2": last_m2,
                    "latest": last_sc,
                    "prev": prev_sc,
                    "delta_3m": round(last_sc - sc_3m, 2) if sc_3m is not None else None,
                    "series": [{"d": d, "v": sc, "m1": m1, "m2": m2} for d, m1, m2, sc in tail],
                }
    except Exception as e:
        print(f"[warn] macro_china_money_supply: {e}")

    # Derive plain-language cycle stage
    ppi = out.get("ppi") or {}
    pmi = out.get("pmi") or {}
    mm = out.get("m1_m2") or {}
    ppi_v = ppi.get("latest")
    ppi_d3 = ppi.get("delta_3m")
    pmi_v = pmi.get("latest")
    sc_v = mm.get("latest")
    sc_d3 = mm.get("delta_3m")

    if ppi_v is not None and pmi_v is not None:
        if ppi_v > 0 and pmi_v >= 50:
            stage, lvl = "价格回升 · 景气扩张（偏复苏补库）", "buy"
            summary = f"工业品价格同比转正（{ppi_v:+.2f}%）且制造业景气站上荣枯线（{pmi_v:.1f}），企业盈利环境明显改善，周期向上共振概率高。"
        elif ppi_v > 0 and pmi_v < 50:
            stage, lvl = "价格回升 · 景气待确认（修复过渡期）", "watch"
            summary = f"工业品出厂价格已转正（{ppi_v:+.2f}%，近3月变化{ppi_d3:+.2f}%），但制造业景气度（{pmi_v:.1f}）仍略低于50荣枯线，属于价格先稳、订单待确认阶段。"
        elif ppi_v <= 0 and (ppi_d3 is not None and ppi_d3 > 0.3):
            stage, lvl = "跌幅收窄 · 去库尾声观察", "watch"
            summary = f"工业品价格仍在负区间（{ppi_v:+.2f}%），但近3月明显收窄（{ppi_d3:+.2f}%），继续盯紧何时稳定转正以及制造业订单能否站上50。"
        else:
            stage, lvl = "需求偏弱 · 去库磨底期", "sell"
            summary = f"工业品价格偏弱（{ppi_v:+.2f}%）且制造业景气低于50（{pmi_v:.1f}），企业仍在消化库存和价格压力，长线更适合逢低分批关注高确定性资产。"
        if sc_v is not None and sc_d3 is not None:
            if sc_d3 > 0:
                summary += f" 活期资金增速差（M1-M2={sc_v:+.2f}%）近3月改善 {sc_d3:+.2f} 个百分点，资金活跃度有所抬头。"
            else:
                summary += f" 活期资金增速差（M1-M2={sc_v:+.2f}%）近3月小幅回落（{sc_d3:+.2f}），市场信心仍在修复。"
    else:
        stage, lvl = "数据更新中", "watch"
        summary = "宏观周期部分序列暂无最新值，请稍后刷新查看。"

    out["cycle_stage"] = stage
    out["cycle_level"] = lvl
    out["cycle_summary"] = summary
    return out


def collect_market_valuation(prev_doc: dict) -> dict:
    import akshare as ak

    prev_mv = prev_doc.get("market_valuation") or {}
    out: dict = {
        "all_pb": prev_mv.get("all_pb"),
        "all_pe": prev_mv.get("all_pe"),
        "buffett": prev_mv.get("buffett"),
    }

    # 1. All-A PB
    try:
        df = ak.stock_a_all_pb()
        if df is not None and len(df):
            df = df.sort_values("date")
            r = df.iloc[-1]
            tail = df.iloc[-36:]
            series = [
                {"d": str(x.get("date"))[:10], "v": _f(x.get("middlePB"), 2)}
                for _, x in tail.iterrows()
                if _f(x.get("middlePB"), 2) is not None
            ]
            q_all = _f(r.get("quantileInAllHistoryMiddlePB"), 4)
            q_10y = _f(r.get("quantileInRecent10YearsMiddlePB"), 4)
            out["all_pb"] = {
                "date": str(r.get("date"))[:10],
                "middle_pb": _f(r.get("middlePB"), 2),
                "equal_pb": _f(r.get("equalWeightAveragePB"), 2),
                "pct_all": round(q_all * 100, 1) if q_all is not None else None,
                "pct_10y": round(q_10y * 100, 1) if q_10y is not None else None,
                "series": series,
            }
    except Exception as e:
        print(f"[warn] stock_a_all_pb: {e}")

    # 2. All-A PE (TTM median & average)
    try:
        df = ak.stock_a_ttm_lyr()
        if df is not None and len(df):
            df = df.sort_values("date")
            r = df.iloc[-1]
            tail = df.iloc[-36:]
            series = [
                {"d": str(x.get("date"))[:10], "v": _f(x.get("middlePETTM"), 2)}
                for _, x in tail.iterrows()
                if _f(x.get("middlePETTM"), 2) is not None
            ]
            q_all = _f(r.get("quantileInAllHistoryMiddlePeTtm"), 4)
            q_10y = _f(r.get("quantileInRecent10YearsMiddlePeTtm"), 4)
            out["all_pe"] = {
                "date": str(r.get("date"))[:10],
                "middle_pe": _f(r.get("middlePETTM"), 2),
                "avg_pe": _f(r.get("averagePETTM"), 2),
                "pct_all": round(q_all * 100, 1) if q_all is not None else None,
                "pct_10y": round(q_10y * 100, 1) if q_10y is not None else None,
                "series": series,
            }
    except Exception as e:
        print(f"[warn] stock_a_ttm_lyr: {e}")

    # 3. Buffett Indicator (Total Market Cap / GDP)
    try:
        df = ak.stock_buffett_index_lg()
        if df is not None and len(df):
            df = df.copy()
            df["_d"] = df["日期"].astype(str).str[:10]
            df["_mc"] = df["总市值"].astype(float)
            df["_gdp"] = df["GDP"].astype(float)
            df = df[(df["_gdp"] > 0) & (df["_mc"] > 0)].sort_values("_d")
            df["_ratio"] = df["_mc"] / df["_gdp"] * 100.0
            ratios = df["_ratio"].tolist()
            last = df.iloc[-1]
            cur_r = float(last["_ratio"])
            pct_all = round(sum(1 for x in ratios if x <= cur_r) / len(ratios) * 100.0, 1)
            r10 = ratios[-2420:] if len(ratios) >= 2420 else ratios
            pct_10y = round(sum(1 for x in r10 if x <= cur_r) / len(r10) * 100.0, 1)
            tail = df.iloc[-750:] if len(df) >= 750 else df
            raw_series = [{"d": x["_d"], "v": round(float(x["_ratio"]), 2)} for _, x in tail.iterrows()]
            out["buffett"] = {
                "date": last["_d"],
                "ratio_pct": round(cur_r, 2),
                "mkt_cap_yi": round(float(last["_mc"]), 1),
                "gdp_yi": round(float(last["_gdp"]), 1),
                "pct_all": pct_all,
                "pct_10y": pct_10y,
                "sample_start": str(df.iloc[0]["_d"]),
                "series": _downsample(raw_series, 48),
            }
    except Exception as e:
        print(f"[warn] stock_buffett_index_lg: {e}")

    pb_q = (out.get("all_pb") or {}).get("pct_all")
    pe_q = (out.get("all_pe") or {}).get("pct_all")
    bf_q = (out.get("buffett") or {}).get("pct_all")
    qs = [x for x in (pb_q, pe_q) if x is not None]
    avg_q = sum(qs) / len(qs) if qs else None

    if avg_q is not None:
        if avg_q <= 35:
            verdict, lvl = "全市场整体偏便宜", "buy"
            detail = f"全A市净率中位数位于历史 {pb_q}% 分位、市盈率中位数位于 {pe_q}% 分位，绝大多数普通股票仍处于历史低估区间。"
        elif avg_q >= 70:
            verdict, lvl = "全市场整体偏贵", "sell"
            detail = f"全A市净率({pb_q}%)与市盈率({pe_q}%)均已来到历史高位，长线需警惕估值回落风险。"
        else:
            verdict, lvl = "全市场估值中性合理", "watch"
            detail = f"全A市净率({pb_q}%)与市盈率({pe_q}%)处于历史中间偏下位置，不贵也不极端便宜。"
        if bf_q is not None:
            bf_r = (out.get("buffett") or {}).get("ratio_pct")
            detail += f" 同时股市总市值占GDP比重为 {bf_r}%（历史分位 {bf_q}%），" + (
                "总量水位偏高，说明更要挑业绩真兑现的票。" if bf_q >= 75 else "总量水位尚属可控。"
            )
    else:
        verdict, lvl, detail = "估值数据更新中", "watch", "暂未取到全A估值分位。"

    out["verdict"] = verdict
    out["level"] = lvl
    out["detail"] = detail
    return out


def collect_global_anchors(prev_doc: dict) -> dict:
    import akshare as ak

    prev_ga = prev_doc.get("global_anchors") or {}
    out: dict = {
        "cn_us_spread": prev_ga.get("cn_us_spread"),
        "copper_gold": prev_ga.get("copper_gold"),
        "dxy_long": prev_ga.get("dxy_long"),
    }

    # 1. CN-US 10Y spread (24m)
    try:
        start_ymd = (datetime.now(CST) - timedelta(days=740)).strftime("%Y%m%d")
        df = ak.bond_zh_us_rate(start_date=start_ymd)
        if df is not None and len(df):
            pts = []
            for _, r in df.iterrows():
                ds = str(r.get("日期") or "")[:10]
                cn10 = _f(r.get("中国国债收益率10年"), 4)
                us10 = _f(r.get("美国国债收益率10年"), 4)
                if ds and cn10 is not None and us10 is not None:
                    pts.append((ds, cn10, us10, round((cn10 - us10) * 100.0, 1)))
            pts.sort(key=lambda x: x[0])
            if pts:
                last_d, cn10, us10, sp = pts[-1]
                base_idx = max(0, len(pts) - 61)
                d60 = round(sp - pts[base_idx][3], 1)
                series = _downsample([{"d": d, "v": s, "cn10": c, "us10": u} for d, c, u, s in pts], 52)
                if d60 > 15:
                    note = f"近3月利差收窄 {abs(d60):.1f}bps，海外高利率对人民币与外资的压制在边际缓解。"
                elif d60 < -15:
                    note = f"近3月利差倒挂走阔 {abs(d60):.1f}bps，外资与成长股估值仍受高美债利率牵制。"
                else:
                    note = f"利差维持深度倒挂（{sp:.1f}bps，近3月变化 {d60:+.1f}bps），需继续盯紧美债何时明显回落。"
                out["cn_us_spread"] = {
                    "date": last_d,
                    "cn10y": round(cn10, 3),
                    "us10y": round(us10, 3),
                    "spread_bps": sp,
                    "delta_60d_bps": d60,
                    "note": note,
                    "series": series,
                }
    except Exception as e:
        print(f"[warn] cn_us_spread: {e}")

    # 2. Copper / Gold Ratio + 3. DXY 1Y from local SQLite
    if DB.exists():
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
        try:
            # Copper/Gold: prefer FUT_GL LME_CU / COMEX_GC, fallback FUT_CN CU0 / AU0
            pair_used = ("国际铜/金", "FUT_GL", "LME_CU", "FUT_GL", "COMEX_GC")
            cu_rows = dict(con.execute(
                "SELECT date, close FROM bars_daily WHERE market='FUT_GL' AND symbol='LME_CU' AND close IS NOT NULL ORDER BY date"
            ).fetchall())
            gc_rows = dict(con.execute(
                "SELECT date, close FROM bars_daily WHERE market='FUT_GL' AND symbol='COMEX_GC' AND close IS NOT NULL ORDER BY date"
            ).fetchall())
            common = sorted(set(cu_rows.keys()) & set(gc_rows.keys()))
            if len(common) < 10:
                pair_used = ("沪铜/沪金", "FUT_CN", "CU0", "FUT_CN", "AU0")
                cu_rows = dict(con.execute(
                    "SELECT date, close FROM bars_daily WHERE market='FUT_CN' AND symbol='CU0' AND close IS NOT NULL ORDER BY date"
                ).fetchall())
                gc_rows = dict(con.execute(
                    "SELECT date, close FROM bars_daily WHERE market='FUT_CN' AND symbol='AU0' AND close IS NOT NULL ORDER BY date"
                ).fetchall())
                common = sorted(set(cu_rows.keys()) & set(gc_rows.keys()))
            if common:
                pts = []
                for d in common[-60:]:
                    cu, gc = float(cu_rows[d]), float(gc_rows[d])
                    if gc > 0:
                        pts.append({"d": d, "v": round(cu / gc, 4), "cu": round(cu, 2), "gc": round(gc, 2)})
                if pts:
                    last = pts[-1]
                    ref = pts[max(0, len(pts) - 21)]
                    chg20 = round((last["v"] - ref["v"]) / ref["v"] * 100.0, 2) if ref["v"] else 0.0
                    if chg20 >= 2.0:
                        note = f"近1月铜金比上行 {chg20:+.2f}%，工业金属跑赢黄金，说明实体复苏预期边际占优。"
                    elif chg20 <= -2.0:
                        note = f"近1月铜金比下行 {chg20:+.2f}%，黄金跑赢铜，资金更偏避险防守。"
                    else:
                        note = f"近1月铜金比窄幅震荡（{chg20:+.2f}%），复苏预期与避险情绪暂处拉锯。"
                    out["copper_gold"] = {
                        "label": pair_used[0],
                        "date": last["d"],
                        "ratio": last["v"],
                        "copper": last["cu"],
                        "gold": last["gc"],
                        "chg_20d_pct": chg20,
                        "note": note,
                        "series": pts,
                    }

            # DXY 1Y trend
            dxy_rows = con.execute(
                "SELECT date, close FROM bars_daily WHERE market='FX' AND symbol='DXY' AND close IS NOT NULL "
                "ORDER BY date DESC LIMIT 250"
            ).fetchall()
            if dxy_rows:
                dxy_asc = [{"d": d, "v": round(float(c), 3)} for d, c in reversed(dxy_rows)]
                last = dxy_asc[-1]
                ref60 = dxy_asc[max(0, len(dxy_asc) - 61)]
                chg60 = round((last["v"] - ref60["v"]) / ref60["v"] * 100.0, 2) if ref60["v"] else 0.0
                if chg60 >= 2.0:
                    note = f"美元近3月走强 {chg60:+.2f}%，对人民币和港股/中概股估值形成一定外部压制。"
                elif chg60 <= -2.0:
                    note = f"美元近3月回落 {chg60:+.2f}%，外部流动性压制缓解，利好非美资产与商品。"
                else:
                    note = f"美元近3月高位震荡（{chg60:+.2f}%），暂未给出明确转向信号。"
                out["dxy_long"] = {
                    "date": last["d"],
                    "latest": last["v"],
                    "chg_60d_pct": chg60,
                    "note": note,
                    "series": _downsample(dxy_asc, 50),
                }
        except Exception as e:
            print(f"[warn] sqlite global_anchors: {e}")
        finally:
            con.close()

    return out


def build_milestones(mc: dict, mv: dict, ga: dict) -> list[dict]:
    ppi = mc.get("ppi") or {}
    pmi = mc.get("pmi") or {}
    mm = mc.get("m1_m2") or {}
    sp = ga.get("cn_us_spread") or {}
    pb = mv.get("all_pb") or {}
    pe = mv.get("all_pe") or {}
    bf = mv.get("buffett") or {}

    ppi_v = ppi.get("latest")
    pmi_v = pmi.get("latest")
    if ppi_v is not None and pmi_v is not None and ppi_v > 0 and pmi_v >= 50:
        m1_lbl, m1_lvl = "已出现向好信号", "buy"
    elif ppi_v is not None and ppi_v > 0:
        m1_lbl, m1_lvl = "部分改善·待确认", "watch"
    else:
        m1_lbl, m1_lvl = "磨底观察中", "sell"

    sc_v = mm.get("latest")
    sc_d3 = mm.get("delta_3m")
    if sc_v is not None and sc_d3 is not None and (sc_v > -1 or sc_d3 > 0.5):
        m2_lbl, m2_lvl = "边际回暖", "buy"
    elif sc_d3 is not None and sc_d3 < -0.5:
        m2_lbl, m2_lvl = "活化偏慢", "sell"
    else:
        m2_lbl, m2_lvl = "低位震荡", "watch"

    us10 = sp.get("us10y")
    sp_bps = sp.get("spread_bps")
    sp_d60 = sp.get("delta_60d_bps")
    if us10 is not None and us10 <= 4.0:
        m3_lbl, m3_lvl = "压制明显缓解", "buy"
    elif sp_d60 is not None and sp_d60 > 15:
        m3_lbl, m3_lvl = "开始松动", "watch"
    else:
        m3_lbl, m3_lvl = "高利率仍压制", "sell"

    pb_q = pb.get("pct_all")
    if pb_q is not None and pb_q <= 35:
        m4_lbl, m4_lvl = "安全边际较好", "buy"
    elif pb_q is not None and pb_q >= 70:
        m4_lbl, m4_lvl = "水位偏高需防回撤", "sell"
    else:
        m4_lbl, m4_lvl = "估值中性", "watch"

    return [
        {
            "title": "1. 工业价格与补库拐点（验证去库尾声）",
            "status_label": m1_lbl,
            "status_level": m1_lvl,
            "current_text": f"工业品价格同比(PPI)={ppi_v if ppi_v is not None else '--'}%（{ppi.get('date') or '--'}）｜制造业PMI={pmi_v if pmi_v is not None else '--'}",
            "bull_signal": "PPI 连续 3 个月以上保持正值，且制造业 PMI 站稳 50 荣枯线上方。",
            "bear_signal": "PPI 再次转负且 PMI 持续低于 49.5，说明企业仍在打价格战去库存。",
        },
        {
            "title": "2. 市场资金活化度（看钱有没有动起来）",
            "status_label": m2_lbl,
            "status_level": m2_lvl,
            "current_text": f"M1-M2剪刀差={sc_v if sc_v is not None else '--'}%（近3月{f'{sc_d3:+.2f}' if sc_d3 is not None else '--'}）",
            "bull_signal": "M1 增速持续快于或逼近 M2，剪刀差向上翻正，企业和居民开始愿意花钱投资。",
            "bear_signal": "M1-M2 剪刀差重新掉头向下走阔，资金继续趴在定期存款里避险。",
        },
        {
            "title": "3. 海外高利率压制（美联储与美债锚）",
            "status_label": m3_lbl,
            "status_level": m3_lvl,
            "current_text": f"美债10Y={us10 if us10 is not None else '--'}%｜中美利差={sp_bps if sp_bps is not None else '--'}bps",
            "bull_signal": "美债 10 年期收益率回落至 4.0% 以下，中美倒挂明显收窄，外资回流成长与港股。",
            "bear_signal": "美债继续停留在 4.5%~5.0% 以上且美元走强，成长股估值长期承压。",
        },
        {
            "title": "4. 全 A 股长期估值水位（便宜还是贵）",
            "status_label": m4_lbl,
            "status_level": m4_lvl,
            "current_text": f"全A市净率分位={pb_q if pb_q is not None else '--'}%｜市盈率分位={pe.get('pct_all') if pe.get('pct_all') is not None else '--'}%｜巴菲特指标={bf.get('ratio_pct') if bf.get('ratio_pct') is not None else '--'}%",
            "bull_signal": "全 A 估值仍处 40% 以下偏低分位，中长线分批配置性价比高。",
            "bear_signal": "全 A 估值快速冲上 70% 以上高位而业绩未跟上，注意逢高控制底仓。",
        },
        {
            "title": "5. 2027 年中综合观察窗（非“自动变盘日”）",
            "status_label": "持续跟踪验证",
            "status_level": "watch",
            "current_text": "结合 2027 半年报业绩预告 + 年中经济会议 + 海外降息路径与 AI 应用商业化兑现",
            "bull_signal": "库存周期回升 + 半年报盈利企稳 + 海外利率松动三者共振，行情从防守转向全面修复。",
            "bear_signal": "若上半年业绩与内需继续弱于预期、海外高利率拖延，所谓“拐点”可能顺延半年以上。",
        },
    ]


def main() -> int:
    if PAUSE_FLAG.exists():
        print("PAUSED_ALL active, skipping ingest_long_cycle")
        return 0
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm)
        signal.alarm(120)

    prev_doc = _read_prev()
    mc = collect_macro_cycle(prev_doc)
    mv = collect_market_valuation(prev_doc)
    ga = collect_global_anchors(prev_doc)
    milestones = build_milestones(mc, mv, ga)

    out = {
        "ok": True,
        "updated_at": _now_iso(),
        "macro_cycle": mc,
        "market_valuation": mv,
        "global_anchors": ga,
        "milestones": milestones,
    }
    _write_json(OUT_FILE, out)
    print(json.dumps({
        "ok": True,
        "cycle_stage": mc.get("cycle_stage"),
        "ppi": (mc.get("ppi") or {}).get("latest"),
        "cpi": (mc.get("cpi") or {}).get("latest"),
        "pmi": (mc.get("pmi") or {}).get("latest"),
        "m1_m2": (mc.get("m1_m2") or {}).get("latest"),
        "all_pb_pct": (mv.get("all_pb") or {}).get("pct_all"),
        "all_pe_pct": (mv.get("all_pe") or {}).get("pct_all"),
        "buffett_pct": (mv.get("buffett") or {}).get("ratio_pct"),
        "spread_bps": (ga.get("cn_us_spread") or {}).get("spread_bps"),
        "copper_gold": (ga.get("copper_gold") or {}).get("ratio"),
        "dxy": (ga.get("dxy_long") or {}).get("latest"),
        "milestones": len(milestones),
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
