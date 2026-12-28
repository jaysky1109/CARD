#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Premarket Playbook Engine (Red/Blue Team + Kaixin Fusion -> Structured Alert Rules).

Generates meta/premarket_playbook_latest.json for:
  1. Market dynamic baseline (SSE / ChiNext / STAR50 support, resistance, 5D avg turnover,
     crash drop threshold, and index-up / market-down divergence threshold).
  2. Per-stock unified battle levels, Blue-Team red-flag qualification, Kaixin historical
     review accuracy & bias, volume rules, and anti-trap ("诱多/诱空") checklist.
  3. Optional AI enrichment ONLY for stocks with dingpan=True (uses the independent
     60/day Dingpan quota pool in meta/dingpan_ai_usage.json).

CLI:
  python3 premarket_playbook.py            # 0-token local build
  python3 premarket_playbook.py --with-ai  # enrich dingpan=True stocks via Dingpan AI pool
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
META = ROOT / "meta"
DASH_DIR = ROOT / "dashboard"
SCRIPTS_DIR = ROOT / "scripts"

WATCHLIST_FILE = META / "dashboard_watchlist.json"
POSITIONS_FILE = META / "watchlist_positions.json"
FUND_FILE = META / "fundamentals_latest.json"
GRAPH_FILE = META / "watchlist_graph.json"
CNINFO_FILE = META / "cninfo_latest.json"
REVIEWS_DIR = META / "kaixin_reviews"
PLAYBOOK_FILE = META / "premarket_playbook_latest.json"

for _p in (str(DASH_DIR), str(SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

try:
    import stock_diagnosis  # noqa: E402
except Exception:
    stock_diagnosis = None

try:
    import daily_kaixin_review  # noqa: E402
except Exception:
    daily_kaixin_review = None

try:
    import analyzer  # noqa: E402
except Exception:
    analyzer = None


def _now_iso() -> str:
    return datetime.now(CST).isoformat(timespec="seconds")


def _today_str() -> str:
    return datetime.now(CST).strftime("%Y-%m-%d")


def _ro_con() -> sqlite3.Connection:
    return sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)


def _read_json(path: Path, default):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def _write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _bar_turnover(b: dict) -> float:
    amt = float(b.get("amount") or 0)
    if amt > 0:
        return amt
    vol = float(b.get("volume") or 0)
    cls = float(b.get("close") or 0)
    if vol > 0 and cls > 0:
        return vol * cls
    return vol


def _load_bars(con: sqlite3.Connection, market: str, symbol: str, limit: int = 260) -> list[dict]:
    rows = con.execute(
        "SELECT date, open, high, low, close, volume, amount FROM bars_daily "
        "WHERE market=? AND symbol=? AND close IS NOT NULL ORDER BY date DESC LIMIT ?",
        (market, symbol, limit),
    ).fetchall()
    return [
        {
            "date": r[0],
            "open": r[1],
            "high": r[2],
            "low": r[3],
            "close": float(r[4]),
            "volume": r[5],
            "amount": r[6],
        }
        for r in reversed(rows)
    ]


def _build_market_playbook(con: sqlite3.Connection | None, fund_codes: list[str], cfg: dict) -> dict:
    specs = [
        ("CN_INDEX", "000001", "上证指数"),
        ("CN_INDEX", "399006", "创业板指"),
        ("CN_INDEX", "000688", "科创50"),
    ]
    indices = {}
    total_avg5_yi = 0.0
    if con is not None:
        for mkt, sym, name in specs:
            bars = _load_bars(con, mkt, sym, limit=30)
            if len(bars) < 5:
                continue
            closes = [float(b["close"]) for b in bars]
            lows = [float(b.get("low") or b["close"]) for b in bars]
            highs = [float(b.get("high") or b["close"]) for b in bars]
            last_c = closes[-1]
            prev_c = closes[-2] if len(closes) >= 2 else last_c
            pct_1d = round((last_c - prev_c) / prev_c * 100.0, 2) if prev_c else 0.0
            ma5 = round(sum(closes[-5:]) / 5.0, 2)
            ma10 = round(sum(closes[-10:]) / 10.0, 2) if len(closes) >= 10 else ma5
            ma20 = round(sum(closes[-20:]) / 20.0, 2) if len(closes) >= 20 else ma10
            support = round(min(ma20, min(lows[-5:])), 2)
            resistance = round(max(highs[-10:]), 2)
            tovs = [_bar_turnover(b) for b in bars[-5:]]
            avg5_yi = round((sum(tovs) / len(tovs)) / 1e8, 1) if tovs else 0.0
            if sym in ("000001", "399006"):
                total_avg5_yi += avg5_yi
            indices[sym] = {
                "market": mkt,
                "symbol": sym,
                "name": name,
                "last_date": bars[-1]["date"],
                "last_close": round(last_c, 2),
                "pct_1d": pct_1d,
                "ma5": ma5,
                "ma10": ma10,
                "ma20": ma20,
                "support": support,
                "resistance": resistance,
                "avg_amount_5d_yi": avg5_yi,
            }

    breadth_summary = {}
    if stock_diagnosis is not None and con is not None and fund_codes:
        try:
            bd = stock_diagnosis.compute_market_breadth(con, fund_codes)
            if bd.get("ok"):
                breadth_summary = {
                    "date": bd.get("date"),
                    "up_pct": bd.get("up_pct"),
                    "state": bd.get("state") or bd.get("regime"),
                    "trin": bd.get("trin"),
                }
        except Exception:
            breadth_summary = {}

    return {
        "indices": indices,
        "avg_total_amount_5d_yi": round(total_avg5_yi, 1),
        "breadth": breadth_summary,
        "risk_thresholds": {
            "crash_drop_pct": float(cfg.get("crash_drop_pct", -2.0)),
            "index_divergence_down_ratio": float(cfg.get("index_divergence_down_ratio", 0.72)),
            "note": "上证翻红但全市场下跌占比≥阈值视为「拉指数掩护出货」；指数放量急跌破支撑视为「崩盘踩踏警戒」。",
        },
    }


def _extract_sector_hint(graph_doc: dict, key: str, note: str) -> dict:
    g = graph_doc.get(key) if isinstance(graph_doc.get(key), dict) else {}
    parts: list[str] = []
    for fk in ("industry", "sector", "main_business", "core_business"):
        val = g.get(fk)
        if isinstance(val, str) and val.strip():
            parts.append(val.strip()[:24])
    kws: list[str] = []
    for lk in ("tags", "concepts", "keywords", "downstream", "upstream"):
        arr = g.get(lk)
        if isinstance(arr, list):
            for x in arr[:4]:
                sx = str(x).strip()
                if sx and sx not in kws:
                    kws.append(sx[:12])
    if note and not parts:
        parts.append(note.strip()[:24])
    return {
        "label": " / ".join(parts[:2]) if parts else "",
        "keywords": kws[:8],
    }


def _summarize_kaixin(kx_doc: dict) -> dict:
    days = [d for d in (kx_doc.get("days") or []) if d.get("review")]
    recent = days[:7]
    total = len(recent)
    acc = sum(1 for d in recent if (d.get("review") or {}).get("status") == "准确")
    part = sum(1 for d in recent if (d.get("review") or {}).get("status") == "部分偏差")
    miss = total - acc - part
    recent_gaps = []
    for d in recent[:3]:
        rev = d.get("review") or {}
        if rev.get("status") in ("部分偏差", "失误") and rev.get("gap"):
            recent_gaps.append(f"{d.get('date','')[-5:]} {rev.get('gap','')[:48]}")
    na = kx_doc.get("next_advice") or {}
    return {
        "recent_total": total,
        "recent_accurate": acc,
        "recent_partial": part,
        "recent_miss": miss,
        "recent_accuracy_pct": round(acc / total * 100.0, 1) if total else 0.0,
        "next_action": na.get("action") or "观望",
        "next_bias": na.get("bias") or "neutral",
        "next_reason": na.get("reason") or "",
        "recent_gaps": recent_gaps,
        "blue_guard": na.get("blue_guard") or {},
        "trigger_prices": na.get("trigger_prices") or {},
    }


def _build_trap_watch(
    pos1y: float | None,
    red_count: int,
    qualification: str,
    recent_gaps: list[str],
    buy_zone_low: float | None,
    resistance: float | None,
) -> list[str]:
    tips: list[str] = []
    if red_count > 0:
        tips.append("蓝军有红雷，冲高拉升优先防主力借利好派发，严禁格局死扛。")
    if pos1y is not None and pos1y >= 65:
        tips.append(
            f"近1年水位偏高（{pos1y:.0f}%），重点防早盘冲高钓鱼线诱多，突破{resistance or '前高'}若无放量或跌破均价线警惕派发。"
        )
    elif qualification in ("normal", "wait_pullback") and buy_zone_low is not None:
        tips.append(
            f"支撑区（{buy_zone_low}附近）防早盘瞬间急砸诱空洗盘；若大盘未崩且无利空，先观察5~10分钟能否缩量收回。"
        )
    if any("保守" in g or "放量突破" in g for g in recent_gaps):
        tips.append("近期复盘偶有缩量磨人后突然脉冲，盘中放量突破压力位时结合板块热度复核。")
    if not tips:
        tips.append("早盘9:30~10:30慎追高慎杀跌，重点看分时均价线与板块强弱同步性。")
    return tips[:3]


def _enrich_stock_with_ai(stock_pb: dict, market_pb: dict) -> dict | None:
    if analyzer is None:
        return None
    sys_prompt = (
        "你是A股/港美股盘前盯盘剧本制定官。只根据给定结构化数据输出简洁JSON，"
        "严禁堆砌RSI/MACD/KDJ/布林/超买超卖等术语，说人话，给可执行纪律。"
        '输出格式：{"ai_focus":"今日最该盯的一件事(≤40字)","ai_trap_warning":"主力最可能的诱多/诱空手法(≤50字)","ai_action_plan":"一句话买卖纪律(≤55字)"}'
    )
    payload = {
        "name": stock_pb["name"],
        "symbol": stock_pb["symbol"],
        "qualification": stock_pb["qualification_label"],
        "blue_guard": stock_pb["blue_guard"],
        "levels": stock_pb["levels"],
        "volume_rules": stock_pb["volume_rules"],
        "kaixin": {
            "next_action": stock_pb["kaixin"]["next_action"],
            "accuracy_7d": f"{stock_pb['kaixin']['recent_accurate']}/{stock_pb['kaixin']['recent_total']}",
            "recent_gaps": stock_pb["kaixin"]["recent_gaps"],
        },
        "position_1y_pct": stock_pb.get("pos_1y_pct"),
        "market_sse": (market_pb.get("indices") or {}).get("000001"),
    }
    try:
        res = analyzer.call_deepseek_dingpan(
            sys_prompt,
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            tag=f"playbook:{stock_pb['market']}:{stock_pb['symbol']}",
            max_tokens=260,
        )
        if isinstance(res, dict) and (res.get("ai_focus") or res.get("ai_action_plan")):
            return {
                "ai_focus": str(res.get("ai_focus") or "").strip()[:80],
                "ai_trap_warning": str(res.get("ai_trap_warning") or "").strip()[:100],
                "ai_action_plan": str(res.get("ai_action_plan") or "").strip()[:120],
                "updated_at": _now_iso(),
            }
    except Exception as e:
        return {"error": str(e)[:120], "updated_at": _now_iso()}
    return None


def _has_cninfo_alert(cninfo_items: list[dict], symbol: str, name: str) -> list[str]:
    bad_words = ("减持", "立案", "辞职", "问询", "监管", "预亏", "下修", "担保", "冻结", "违约", "诉讼")
    hits = []
    for it in cninfo_items[:200]:
        title = str(it.get("title") or it.get("announcementTitle") or "")
        code = str(it.get("code") or it.get("secCode") or "")
        if (symbol and code == symbol) or (name and len(name) >= 2 and name in title):
            if any(w in title for w in bad_words):
                hits.append(title[:50])
                if len(hits) >= 2:
                    break
    return hits


def generate_playbook(use_ai: bool = False) -> dict:
    wl_doc = _read_json(WATCHLIST_FILE, {"items": []})
    wl_items = wl_doc.get("items") or []
    pos_doc = _read_json(POSITIONS_FILE, {})
    fund_doc = _read_json(FUND_FILE, {})
    fund_by_code = fund_doc.get("by_code") or {}
    fund_codes = list(fund_by_code.keys())
    graph_doc = _read_json(GRAPH_FILE, {})
    cninfo_items = (_read_json(CNINFO_FILE, {})).get("items") or []
    cfg = analyzer.get_dingpan_config() if analyzer is not None else {}

    # Preserve previously generated AI notes when running 0-token refresh
    prev_pb = _read_json(PLAYBOOK_FILE, {})
    prev_ai_map: dict[str, dict] = {}
    for s in (prev_pb.get("stocks") or []):
        if s.get("market") and s.get("symbol") and isinstance(s.get("ai_note"), dict) and not s["ai_note"].get("error"):
            prev_ai_map[f"{s['market']}:{s['symbol']}"] = s["ai_note"]

    con = _ro_con() if DB.exists() else None
    try:
        market_pb = _build_market_playbook(con, fund_codes, cfg)
        idx_closes_map: dict[str, list[float]] = {}
        idx_bear_map: dict[str, bool] = {}
        if con is not None:
            for mk, im, isym in (("CN", "CN_INDEX", "000001"), ("HK", "HK", "HSI"), ("US", "US", "SPX")):
                ibars = _load_bars(con, im, isym, limit=120)
                cl = [float(b["close"]) for b in reversed(ibars)]
                idx_closes_map[mk] = cl
                idx_bear_map[mk] = bool(len(cl) >= 20 and cl[0] < (sum(cl[:20]) / 20.0) * 0.99)

        sec_doc = _read_json(META / "sectors_latest.json", {"hot": [], "core": []})
        sec_pool = list(sec_doc.get("hot") or []) + list(sec_doc.get("core") or [])
        macro_cache: dict[str, dict] = {}
        risk_news_rows = []
        if con is not None:
            try:
                risk_news_rows = con.execute("SELECT source, title FROM news ORDER BY id DESC LIMIT 400").fetchall()
            except Exception:
                risk_news_rows = []
        if stock_diagnosis is not None:
            for mk in ("CN", "HK", "US"):
                try:
                    macro_cache[mk] = stock_diagnosis.compute_macro_regime_7d(
                        ROOT, idx_closes_map.get(mk) or [], idx_bear_map.get(mk, False), risk_news_rows
                    )
                except Exception:
                    macro_cache[mk] = {"regime": "平稳", "score": 0, "dims": []}

        stocks_out: list[dict] = []
        for it in wl_items:
            m = str(it.get("market") or "CN").upper()
            sym = str(it.get("symbol") or "").strip().upper()
            name = str(it.get("name") or sym)
            key = f"{m}:{sym}"
            is_dp = bool(it.get("dingpan", False))

            bars = _load_bars(con, m, sym, limit=260) if (con is not None and sym) else []
            last_close = round(float(bars[-1]["close"]), 3) if bars else None
            last_date = bars[-1]["date"] if bars else None
            prev_close = float(bars[-2]["close"]) if len(bars) >= 2 else last_close
            pct_1d = round((last_close - prev_close) / prev_close * 100.0, 2) if (last_close and prev_close) else 0.0

            # 1-year watermark
            pos_1y_pct = None
            if bars:
                win250 = [float(b["close"]) for b in bars[-250:]]
                lo1y, hi1y = min(win250), max(win250)
                pos_1y_pct = round((last_close - lo1y) / (hi1y - lo1y) * 100.0, 1) if hi1y > lo1y else 50.0

            # 5D avg turnover (consistent unit)
            tovs5 = [_bar_turnover(b) for b in bars[-5:]] if bars else []
            avg5_yi = round((sum(tovs5) / len(tovs5)) / 1e8, 2) if tovs5 else None

            # Blue-Team Financial Diagnosis
            fin_diag = {"ok": False}
            if stock_diagnosis is not None and sym:
                try:
                    mkt_cap_yi = (fund_by_code.get(sym) or {}).get("mkt_cap_yi") if m == "CN" else None
                    fin_diag = stock_diagnosis.compute_financial_diagnosis(m, sym, ROOT, last_close, mkt_cap_yi)
                except Exception:
                    fin_diag = {"ok": False}
            red_cnt = int(fin_diag.get("red_count") or 0) if fin_diag.get("ok") else 0
            warn_cnt = int(fin_diag.get("warn_count") or 0) if fin_diag.get("ok") else 0
            ann_alerts = _has_cninfo_alert(cninfo_items, sym, name) if m == "CN" else []
            has_severe = bool(ann_alerts)

            # V2 Short/Mid & Deep Diag
            short_res, mid_res, deep_diag = {}, {}, {}
            if stock_diagnosis is not None and len(bars) >= 20:
                try:
                    short_res, mid_res = stock_diagnosis.compute_v2_short_mid(
                        m, sym, bars, idx_closes_map.get(m) or [], idx_bear_map.get(m, False),
                        fund_by_code, ann_alerts, has_severe, fin_diag,
                    )
                    deep_diag = stock_diagnosis.compute_stock_deep_diag(
                        m, sym, bars, idx_closes_map.get(m) or [], idx_bear_map.get(m, False),
                        fin_diag, short_res, mid_res,
                        macro_regime_override=macro_cache.get(m),
                    )
                except Exception:
                    pass

            # Kaixin Review (reuse fresh cache for today, else sync)
            kx_path = REVIEWS_DIR / f"{m}_{sym}.json"
            kx_doc = _read_json(kx_path, {})
            if (
                not kx_doc
                or not (kx_doc.get("next_advice") or {}).get("trigger_prices")
                or (last_date and (kx_doc.get("next_advice") or {}).get("based_on_date") != last_date)
            ):
                if daily_kaixin_review is not None and con is not None and len(bars) >= 6:
                    try:
                        kx_doc = daily_kaixin_review.sync_stock_review(m, sym, name, con=con)
                    except Exception:
                        pass
            kx_sum = _summarize_kaixin(kx_doc)

            # Full Integrated Diagnosis (T x M x L + S0-S9 + 18Y Calibration)
            pos_info = pos_doc.get(key) if isinstance(pos_doc.get(key), dict) else None
            ge_item = graph_doc.get(key) if isinstance(graph_doc, dict) else {}
            sec_matches_pb = []
            if sec_pool:
                wl_blob = f"{name} {(ge_item or {}).get('business') or ''} {it.get('note') or ''}"
                for sc in sec_pool:
                    sn = str(sc.get("name") or "")
                    if sn and sn in wl_blob:
                        sec_matches_pb.append({
                            "name": sn, "symbol": sc.get("symbol"),
                            "pct_1d": sc.get("pct_1d"), "pct_5d": sc.get("pct_5d"),
                            "stage_tag": sc.get("stage_tag") or "常规震荡",
                        })
            idg = {}
            if stock_diagnosis is not None and bars:
                try:
                    idg = stock_diagnosis.compute_integrated_stock_decision(
                        m, sym, name, bars,
                        macro_cache.get(m) or {"regime": "平稳", "score": 0, "dims": []},
                        deep_diag, short_res, mid_res, {}, fin_diag,
                        peer_panel=ge_item if isinstance(ge_item, dict) else None,
                        sector_matches=sec_matches_pb,
                        ann_alerts=ann_alerts,
                        position=pos_info,
                        root_dir=ROOT,
                    )
                except Exception:
                    idg = {}

            prof_d = (idg.get("company_profile") or {}) if idg.get("ok") else (fin_diag.get("company_profile") or {})
            stg_d = (idg.get("stratified_strategy") or {}) if idg.get("ok") else {}
            s1_d = (idg.get("step1_macro") or {}) if idg.get("ok") else (macro_cache.get(m) or {})
            s5_d = (idg.get("step5_final") or {}) if idg.get("ok") else {}
            lv5_d = s5_d.get("levels") or {}
            tv_d = (deep_diag.get("tv_signals") or {}) if isinstance(deep_diag, dict) else {}
            tvm_d = tv_d.get("metrics") or {}
            cr_d = stg_d.get("calibrated_rules") or {}

            sc_code = str(stg_d.get("stratum_code") or "")
            sc_level = str(stg_d.get("level") or "")
            if sc_code in ("S0", "S1"):
                qual, qual_label = "avoid", f"{sc_code}·{stg_d.get('stratum_name') or '回避/禁入'}"
            elif sc_code == "S2":
                qual, qual_label = "short_only_red_flag", f"{sc_code}·{stg_d.get('stratum_name') or '红雷短线'}"
            elif sc_code in ("S4", "S7") or (sc_code == "S3" and sc_level == "buy"):
                qual, qual_label = "normal", f"{sc_code}·{stg_d.get('stratum_name') or idg.get('final_rating') or '可配置'}"
            elif sc_code:
                qual, qual_label = "wait_pullback", f"{sc_code}·{stg_d.get('stratum_name') or idg.get('final_rating') or '等回踩'}"
            else:
                short_lvl = str(short_res.get("rating_level") or "watch")
                mid_lvl = str(mid_res.get("mid_level") or "watch")
                mkt_weak = bool(idx_bear_map.get(m, False))
                if (red_cnt > 0 or has_severe) and (short_lvl in ("sell", "danger") or mid_lvl in ("sell", "danger")):
                    qual, qual_label = "avoid", "回避/拉黑"
                elif red_cnt > 0 or has_severe:
                    qual, qual_label = "short_only_red_flag", "蓝军有雷·仅轻仓短线"
                elif mkt_weak or (pos_1y_pct is not None and pos_1y_pct >= 65) or short_lvl == "watch":
                    qual, qual_label = "wait_pullback", "好公司等回踩"
                else:
                    qual, qual_label = "normal", "可按趋势正常操作"

            tp = kx_sum.get("trigger_prices") or {}
            if not tp and deep_diag:
                tp_dd = deep_diag.get("triggers") or deep_diag.get("trigger_prices") or {}
                tp = {
                    "resistance": tp_dd.get("resistance"),
                    "ma5_next": tp_dd.get("ma5_price") or tp_dd.get("ma5_next"),
                    "ma10_next": tp_dd.get("ma10_price") or tp_dd.get("ma10_next"),
                    "ma20_next": tp_dd.get("ma20_price") or tp_dd.get("ma20_next"),
                    "macd_flip_price": tp_dd.get("macd_crit_price") or tp_dd.get("macd_crit") or tp_dd.get("macd_flip_price"),
                    "macd_flat_days": tp_dd.get("flat_turn_days") or tp_dd.get("flat_days") or tp_dd.get("macd_flat_days"),
                    "kaixin_support": (kx_doc.get("next_advice") or {}).get("support"),
                    "core_defense": tp_dd.get("ma20_price") or tp_dd.get("ma20_next"),
                }

            core_def = tp.get("core_defense")
            kx_sup = tp.get("kaixin_support")
            resistance = tp.get("resistance")
            base_sup = kx_sup if kx_sup is not None else core_def
            if qual == "avoid" or base_sup is None:
                buy_low, buy_high = None, None
            else:
                buy_low = round(float(base_sup), 2)
                buy_high = round(float(base_sup) * 1.015, 2)

            blue_guard = kx_sum.get("blue_guard") or {
                "ok": bool(fin_diag.get("ok")),
                "red_count": red_cnt,
                "warn_count": warn_cnt,
                "verdict": fin_diag.get("verdict") or "待核验",
                "verdict_level": fin_diag.get("verdict_level") or "neutral",
                "downgraded": bool(red_cnt > 0 and qual == "short_only_red_flag"),
                "guard_note": (
                    f"检出 {red_cnt} 项红雷" if red_cnt > 0 else ("蓝军无红雷" if fin_diag.get("ok") else "待核验财报")
                ),
            }

            trap_watch = _build_trap_watch(
                pos_1y_pct, red_cnt, qual, kx_sum.get("recent_gaps") or [], buy_low, resistance
            )
            fkv_d = (fin_diag.get("metrics") or {}) if fin_diag.get("ok") else {}
            diagnosis_bundle = {
                "tier_tag": prof_d.get("tier_tag"),
                "ownership_tier": prof_d.get("ownership_tier"),
                "ownership_label": prof_d.get("ownership_label"),
                "actual_controller": prof_d.get("actual_controller"),
                "model_code": prof_d.get("model_code"),
                "model_short": prof_d.get("model_short"),
                "leader_tier": prof_d.get("leader_tier"),
                "leader_label": prof_d.get("leader_label"),
                "stratum_code": stg_d.get("stratum_code"),
                "stratum_name": stg_d.get("stratum_name"),
                "stratum_tagline": stg_d.get("stratum_tagline"),
                "final_rating": idg.get("final_rating") or short_res.get("rating") or "观望",
                "final_level": idg.get("final_level") or "watch",
                "position_cap": idg.get("position_cap") or "",
                "core_weapon": cr_d.get("core_weapon") or "",
                "defense_rule": cr_d.get("defense_rule") or "",
                "upgrade_trigger": stg_d.get("upgrade_trigger") or "",
                "downgrade_trigger": stg_d.get("downgrade_trigger") or "",
                "action_empty": s5_d.get("action_empty") or stg_d.get("action_empty") or "",
                "action_hold": s5_d.get("action_hold") or stg_d.get("action_hold") or "",
                "top_risks": (s5_d.get("top_risks") or [])[:2],
                "axes": stg_d.get("axes") or [],
                "score_100": deep_diag.get("total_score") if isinstance(deep_diag, dict) else None,
                "supertrend_line": lv5_d.get("supertrend_line") or tvm_d.get("st_line"),
                "supertrend_dir": lv5_d.get("supertrend_dir") or tvm_d.get("st_dir"),
                "macro_regime": s1_d.get("regime"),
                "macro_score": s1_d.get("score"),
                "core_pe": fkv_d.get("core_pe"),
                "net_cash_ratio": fkv_d.get("net_cash_ratio"),
                "ttm_net_cash_ratio": fkv_d.get("ttm_net_cash_ratio"),
                "tv_active": [x.get("name") for x in (tv_d.get("active_signals") or [])][:3],
                "tv_muted": [x.get("name") for x in (tv_d.get("muted_signals") or [])][:3],
            }
            stock_pb = {
                "market": m,
                "symbol": sym,
                "name": name,
                "dingpan": is_dp,
                "last_date": last_date,
                "last_close": last_close,
                "pct_1d": pct_1d,
                "pos_1y_pct": pos_1y_pct,
                "has_position": bool(pos_info),
                "cost_price": pos_info.get("cost_price") if pos_info else None,
                "qualification": qual,
                "qualification_label": qual_label,
                "short_rating": short_res.get("rating") or "观望",
                "mid_rating": mid_res.get("mid_rating") or "观望",
                "blue_guard": blue_guard,
                "ann_alerts": ann_alerts,
                "levels": {
                    "last_close": last_close,
                    "resistance": resistance,
                    "buy_zone_low": buy_low,
                    "buy_zone_high": buy_high,
                    "short_warn_ma5": tp.get("ma5_next"),
                    "mid_warn_ma10": tp.get("ma10_next"),
                    "macd_flip_price": tp.get("macd_flip_price"),
                    "macd_flat_days": tp.get("macd_flat_days"),
                    "core_defense_ma20": core_def,
                    "supertrend_line": diagnosis_bundle.get("supertrend_line"),
                    "supertrend_dir": diagnosis_bundle.get("supertrend_dir"),
                },
                "diagnosis": diagnosis_bundle,
                "volume_rules": {
                    "avg_amount_5d_yi": avg5_yi,
                    "breakout_vol_ratio": 1.5,
                    "pullback_vol_ratio_max": 0.9,
                    "panic_drop_pct": -4.5,
                },
                "kaixin": {
                    "recent_total": kx_sum["recent_total"],
                    "recent_accurate": kx_sum["recent_accurate"],
                    "recent_partial": kx_sum["recent_partial"],
                    "recent_miss": kx_sum["recent_miss"],
                    "recent_accuracy_pct": kx_sum["recent_accuracy_pct"],
                    "next_action": kx_sum["next_action"],
                    "next_bias": kx_sum["next_bias"],
                    "recent_gaps": kx_sum["recent_gaps"],
                },
                "sector_hint": _extract_sector_hint(graph_doc, key, str(it.get("note") or "")),
                "trap_watch": trap_watch,
                "ai_note": prev_ai_map.get(key) if is_dp else None,
            }

            if use_ai and is_dp:
                ai_note = _enrich_stock_with_ai(stock_pb, market_pb)
                if ai_note:
                    stock_pb["ai_note"] = ai_note

            stocks_out.append(stock_pb)

        stocks_out.sort(key=lambda x: (0 if x.get("dingpan") else 1, x.get("market", ""), x.get("symbol", "")))
        dp_count = sum(1 for x in stocks_out if x.get("dingpan"))
        doc = {
            "date": _today_str(),
            "generated_at": _now_iso(),
            "use_ai": bool(use_ai),
            "dingpan_count": dp_count,
            "total_count": len(stocks_out),
            "market_playbook": market_pb,
            "stocks": stocks_out,
        }
        _write_json(PLAYBOOK_FILE, doc)
        return doc
    finally:
        if con is not None:
            con.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Build premarket playbook JSON")
    parser.add_argument("--with-ai", action="store_true", help="Enrich dingpan=True stocks using Dingpan AI quota")
    args = parser.parse_args()
    doc = generate_playbook(use_ai=args.with_ai)
    print(
        f"[{doc['generated_at']}] premarket_playbook built: "
        f"total={doc['total_count']} dingpan={doc['dingpan_count']} use_ai={doc['use_ai']}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
