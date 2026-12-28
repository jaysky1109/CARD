#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Daily Kaixin 3.0 Advice & Post-Close Review Engine (0 LLM Tokens).

For each watchlist stock:
  1. Generates today's / each day's pre-market advice based on Kaixin 3.0 rules
     (Market environment + Relative strength vs index + MA alignment + Volume + Support/Resistance).
  2. Automatically reviews previous advice against actual OHLC + volume + index alpha,
     scoring accuracy ("准确" / "部分偏差" / "失误") and pinpointing the exact gap.
  3. Persists per-stock review history to meta/kaixin_reviews/{market}_{symbol}.json.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
META = ROOT / "meta"
WATCHLIST_FILE = META / "dashboard_watchlist.json"
REVIEWS_DIR = META / "kaixin_reviews"
DASH_DIR = ROOT / "dashboard"

if str(DASH_DIR) not in sys.path:
    sys.path.insert(0, str(DASH_DIR))
try:
    import stock_diagnosis  # noqa: E402
except Exception:
    stock_diagnosis = None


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


def _ema_series(vals: list[float], period: int) -> list[float]:
    if not vals:
        return []
    a = 2.0 / (period + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(a * v + (1.0 - a) * out[-1])
    return out


def _calc_unified_triggers(bars: list[dict], kaixin_sup: float | None, kaixin_res: float | None) -> dict:
    """Compute unified 4 closing trigger prices aligned with stock_diagnosis.py."""
    closes = [float(b["close"]) for b in bars if b.get("close") is not None]
    n = len(closes)
    c = closes[-1] if n else None
    ma5_next = round(sum(closes[-4:]) / 4.0, 3) if n >= 4 else None
    ma10_next = round(sum(closes[-9:]) / 9.0, 3) if n >= 9 else None
    ma20_next = round(sum(closes[-19:]) / 19.0, 3) if n >= 19 else None

    macd_crit = None
    macd_dist_pct = None
    flat_days = None
    if n >= 26 and c is not None and c > 0:
        a12, a26, a9 = 2.0 / 13.0, 2.0 / 27.0, 2.0 / 10.0
        e12_s = _ema_series(closes, 12)
        e26_s = _ema_series(closes, 26)
        dif_s = [a - b for a, b in zip(e12_s, e26_s)]
        dea_s = _ema_series(dif_s, 9)
        hist_now = 2.0 * (dif_s[-1] - dea_s[-1])
        e12_now, e26_now, dea_now = e12_s[-1], e26_s[-1], dea_s[-1]
        raw_crit = (dea_now - ((1.0 - a12) * e12_now - (1.0 - a26) * e26_now)) / (a12 - a26)
        if raw_crit > 0:
            macd_crit = round(raw_crit, 3)
            macd_dist_pct = round((macd_crit - c) / c * 100.0, 2)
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

    core_defense = round(ma20_next, 2) if ma20_next is not None else kaixin_sup
    return {
        "resistance": kaixin_res,
        "ma5_next": ma5_next,
        "ma10_next": ma10_next,
        "ma20_next": ma20_next,
        "macd_flip_price": macd_crit,
        "macd_dist_pct": macd_dist_pct,
        "macd_flat_days": flat_days,
        "kaixin_support": kaixin_sup,
        "core_defense": core_defense,
    }


def _now_iso() -> str:
    return datetime.now(CST).isoformat(timespec="seconds")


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


def _ref_index_for(market: str, symbol: str) -> tuple[str, str, str]:
    m = market.upper()
    s = symbol.upper()
    if m == "CN":
        if s.startswith(("300", "301")):
            return ("CN_INDEX", "399006", "创业板指")
        if s.startswith("688"):
            return ("CN_INDEX", "000688", "科创50")
        return ("CN_INDEX", "000001", "上证指数")
    if m == "HK":
        return ("HK", "HSI", "恒生指数")
    return ("US", "SPX", "标普500")


def _compute_advice_from_history(bars: list[dict], idx_bars: list[dict], ref_name: str) -> dict:
    """Compute Kaixin 3.0 advice using history bars up to T-1 (last bar in `bars`)."""
    closes = [float(b["close"]) for b in bars if b.get("close") is not None]
    if len(closes) < 5:
        return {
            "action": "数据积累中，先观望",
            "bias": "neutral",
            "reason": "历史日线不足5日，暂不形成趋势依据。",
            "support": None,
            "resistance": None,
        }

    c = closes[-1]
    prev_c = closes[-2] if len(closes) >= 2 else c
    pct1 = round((c - prev_c) / prev_c * 100, 2) if prev_c else 0.0
    ma5 = sum(closes[-5:]) / 5.0
    ma10 = sum(closes[-10:]) / 10.0 if len(closes) >= 10 else ma5
    ma20 = sum(closes[-20:]) / 20.0 if len(closes) >= 20 else ma10

    lows_20 = [float(b.get("low") or b["close"]) for b in bars[-20:]]
    highs_20 = [float(b.get("high") or b["close"]) for b in bars[-20:]]
    support = round(max(min(lows_20[-5:]), ma20 * 0.985) if c >= ma20 else min(lows_20[-10:]), 2)
    resistance = round(max(highs_20[-10:]), 2)

    # 5-day relative strength vs index
    alpha_5d = None
    if len(closes) >= 6 and len(idx_bars) >= 6:
        ic0 = float(idx_bars[-1]["close"])
        ic5 = float(idx_bars[-6]["close"])
        if closes[-6] and ic5:
            s5 = (c - closes[-6]) / closes[-6] * 100.0
            i5 = (ic0 - ic5) / ic5 * 100.0
            alpha_5d = round(s5 - i5, 2)

    # Volume vs 5d avg (consistent turnover amount)
    vols = [_bar_turnover(b) for b in bars[-6:]]
    vol_ratio = 1.0
    if len(vols) >= 2 and sum(vols[:-1]) > 0:
        avg_prev = sum(vols[:-1]) / len(vols[:-1])
        vol_ratio = round(vols[-1] / avg_prev, 2) if avg_prev > 0 else 1.0

    # Market state
    idx_ma20 = None
    if len(idx_bars) >= 20:
        idx_closes = [float(x["close"]) for x in idx_bars[-20:]]
        idx_ma20 = sum(idx_closes) / 20.0
    mkt_weak = bool(idx_ma20 and float(idx_bars[-1]["close"]) < idx_ma20 * 0.99)

    if c > ma5 > ma10 > ma20:
        ma_desc = "均线多头排列"
    elif c >= ma20:
        ma_desc = "站稳20日线"
    else:
        ma_desc = "处于20日线下方偏弱"

    alpha_desc = f"近5日相对{ref_name}{alpha_5d:+.2f}%" if alpha_5d is not None else "参照同步"

    # Decision tree aligned with Kaixin 3.0
    if c > ma5 > ma10 > ma20 and (alpha_5d is None or alpha_5d >= 0) and pct1 < 5.0:
        if vol_ratio < 0.85 and pct1 <= 0.5:
            action = "回踩支撑低吸观察"
            bias = "bull"
            reason = f"{ma_desc}且缩量回踩(量比{vol_ratio})，{alpha_desc}，守住{support}可低吸试错。"
        else:
            action = "顺势持有观察（不追高）"
            bias = "bull"
            reason = f"{ma_desc}且趋势占优({alpha_desc})，大盘{'偏弱注意控仓' if mkt_weak else '尚稳'}，以{support}为防守持有。"
    elif c >= ma20 and (alpha_5d is not None and alpha_5d >= 1.0):
        action = "回踩均线观察"
        bias = "bull"
        reason = f"{ma_desc}且明显强于{ref_name}({alpha_5d:+.2f}%)，不追脉冲，回踩{support}附近企稳再看。"
    elif c < ma20 and (alpha_5d is not None and alpha_5d < -1.0):
        action = "偏弱防守观望"
        bias = "bear"
        reason = f"{ma_desc}且弱于{ref_name}({alpha_5d:+.2f}%)，资金承接不足，先观望等待站回{round(ma20,2)}。"
    else:
        action = "震荡观望（严禁追高）"
        bias = "neutral"
        reason = f"{ma_desc}、{alpha_desc}、量比{vol_ratio}，方向未明，观察{support}~{resistance}区间选择。"

    return {
        "action": action,
        "bias": bias,
        "reason": reason,
        "support": support,
        "resistance": resistance,
        "ma_desc": ma_desc,
        "alpha_5d": alpha_5d,
        "vol_ratio": vol_ratio,
    }


def _evaluate_review(advice: dict, day_bar: dict, prev_bar: dict, idx_day_pct: float | None) -> dict:
    """Compare advice made before `day_bar` against what actually happened on `day_bar`."""
    c = float(day_bar["close"])
    pc = float(prev_bar["close"])
    hi = float(day_bar.get("high") or c)
    lo = float(day_bar.get("low") or c)
    pct = round((c - pc) / pc * 100, 2) if pc else 0.0
    alpha = round(pct - idx_day_pct, 2) if idx_day_pct is not None else None

    amt_cur = _bar_turnover(day_bar)
    amt_prev = _bar_turnover(prev_bar)
    vol_chg = round((amt_cur - amt_prev) / amt_prev * 100, 1) if amt_prev > 0 else None

    sup = advice.get("support")
    res = advice.get("resistance")
    bias = advice.get("bias", "neutral")

    broke_sup = bool(sup and c < sup)
    hit_res = bool(res and hi >= res)

    if bias == "bull":
        if pct >= 0.3 or (alpha is not None and alpha >= 0.5 and not broke_sup):
            status = "准确"
            gap = f"实际收{pct:+.2f}%{'（跑赢指数'+f'{alpha:+.2f}%'+'）' if alpha is not None else ''}，守住支撑{sup}，顺势逻辑兑现。"
        elif not broke_sup and pct > -1.5:
            status = "部分偏差"
            gap = f"差在拉升动能不足（收{pct:+.2f}%），虽未破支撑{sup}，但未走出预期强攻节奏。"
        else:
            status = "失误"
            gap = f"差在承接力度弱于预期：实际收{pct:+.2f}%{'，跌破支撑位'+str(sup) if broke_sup else ''}，低估了抛压或大盘拖累。"
    elif bias == "bear":
        if pct <= 0.3 or (alpha is not None and alpha <= 0):
            status = "准确"
            gap = f"实际收{pct:+.2f}%，防守观望判断准确，成功避开弱势回撤或跑输风险。"
        elif pct >= 2.0 and (vol_chg is None or vol_chg >= 20):
            status = "失误"
            gap = f"差在低估了突发反抽力度：当日放量{f'+{vol_chg}%' if vol_chg else ''}收涨{pct:+.2f}%，趋势出现反转迹象。"
        else:
            status = "部分偏差"
            gap = f"实际小幅反抽{pct:+.2f}%，但整体未彻底摆脱弱势区间，差在短线节奏判断偏保守。"
    else:  # neutral
        if -1.5 <= pct <= 1.8 and not broke_sup:
            status = "准确"
            gap = f"实际收{pct:+.2f}%，维持区间震荡，不追高策略印证。"
        elif pct >= 2.0 or (hit_res and pct > 1.5):
            status = "部分偏差"
            gap = f"差在未能提前预判到盘中放量突破（收{pct:+.2f}%{f'，成交较前日{vol_chg:+.1f}%' if vol_chg is not None else ''}），策略偏保守。"
        else:
            status = "部分偏差"
            gap = f"实际收{pct:+.2f}%{'，跌破支撑'+str(sup) if broke_sup else ''}，波动超出震荡预期。"

    return {
        "status": status,
        "gap": gap,
        "actual_close": round(c, 3),
        "actual_pct": pct,
        "actual_high": round(hi, 3),
        "actual_low": round(lo, 3),
        "actual_alpha": alpha,
        "vol_chg_pct": vol_chg,
    }


def _load_bars(con: sqlite3.Connection, market: str, symbol: str, limit: int = 45) -> list[dict]:
    rows = con.execute(
        "SELECT date, open, high, low, close, volume, amount FROM bars_daily "
        "WHERE market=? AND symbol=? AND close IS NOT NULL ORDER BY date DESC LIMIT ?",
        (market, symbol, limit),
    ).fetchall()
    return [
        {"date": r[0], "open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume": r[5], "amount": r[6]}
        for r in reversed(rows)
    ]


def sync_stock_review(
    market: str,
    symbol: str,
    name: str = "",
    con: sqlite3.Connection | None = None,
    force_recalc_recent: bool = False,
) -> dict:
    market = market.upper()
    symbol = symbol.upper()
    rpath = REVIEWS_DIR / f"{market}_{symbol}.json"
    doc = _read_json(rpath, {"market": market, "symbol": symbol, "name": name or symbol, "days": []})
    if name:
        doc["name"] = name

    own_con = False
    if con is None:
        if not DB.exists():
            return doc
        con = _ro_con()
        own_con = True

    try:
        bars = _load_bars(con, market, symbol, limit=45)
        if len(bars) < 6:
            return doc
        ref_mkt, ref_sym, ref_name = _ref_index_for(market, symbol)
        idx_bars = _load_bars(con, ref_mkt, ref_sym, limit=45)
        idx_map = {}
        for i in range(1, len(idx_bars)):
            if idx_bars[i].get("close") is None or idx_bars[i - 1].get("close") is None:
                continue
            c0, c1 = float(idx_bars[i]["close"]), float(idx_bars[i - 1]["close"])
            if c1:
                idx_map[idx_bars[i]["date"]] = round((c0 - c1) / c1 * 100, 2)

        days_by_date = {d["date"]: d for d in (doc.get("days") or []) if d.get("date")}

        # Backfill/review last 7 trading days if missing, pending, or tainted by old volume/amount unit mix
        start_i = max(5, len(bars) - 7)
        for i in range(start_i, len(bars)):
            d_str = bars[i]["date"]
            hist_bars = bars[:i]
            hist_idx = [x for x in idx_bars if x["date"] < d_str]
            rec = days_by_date.get(d_str)
            old_note = (rec or {}).get("user_note", "") if isinstance(rec, dict) else ""
            old_vr = ((rec or {}).get("advice") or {}).get("vol_ratio") if isinstance(rec, dict) else None
            old_vc = ((rec or {}).get("review") or {}).get("vol_chg_pct") if isinstance(rec, dict) else None
            tainted = bool(
                (old_vr is not None and old_vr < 0.2)
                or (old_vc is not None and abs(float(old_vc)) > 300.0)
            )
            if not rec or force_recalc_recent or tainted:
                adv = _compute_advice_from_history(hist_bars, hist_idx, ref_name)
                rec = {
                    "date": d_str,
                    "advice": adv,
                    "review": None,
                    "user_note": old_note,
                }
            if rec.get("review") is None:
                rec["review"] = _evaluate_review(rec["advice"], bars[i], bars[i - 1], idx_map.get(d_str))
            days_by_date[d_str] = rec

        # Also prepare "next_advice" based on all bars up to latest date (for next trading day)
        next_adv = _compute_advice_from_history(bars, idx_bars, ref_name)

        # Fuse Blue-Team financial red-flag circuit breaker (防雷熔断)
        blue_guard = {
            "ok": False,
            "red_count": 0,
            "warn_count": 0,
            "verdict": "待核验",
            "verdict_level": "neutral",
            "downgraded": False,
            "guard_note": "暂无本地财报体检数据，请结合公告人工复核。",
        }
        if stock_diagnosis is not None:
            try:
                fund_by_code = (_read_json(META / "fundamentals_latest.json", {})).get("by_code") or {}
                mkt_cap_yi = (fund_by_code.get(symbol) or {}).get("mkt_cap_yi") if market == "CN" else None
                latest_close = float(bars[-1]["close"]) if bars[-1].get("close") is not None else None
                fin_diag = stock_diagnosis.compute_financial_diagnosis(market, symbol, ROOT, latest_close, mkt_cap_yi)
                if fin_diag.get("ok"):
                    red_cnt = int(fin_diag.get("red_count") or 0)
                    warn_cnt = int(fin_diag.get("warn_count") or 0)
                    verdict = str(fin_diag.get("verdict") or "正常")
                    blue_guard = {
                        "ok": True,
                        "red_count": red_cnt,
                        "warn_count": warn_cnt,
                        "verdict": verdict,
                        "verdict_level": str(fin_diag.get("verdict_level") or "neutral"),
                        "downgraded": False,
                        "guard_note": (
                            f"蓝军检出 {red_cnt} 项红雷（{verdict}），严禁当价值股低吸死扛"
                            if red_cnt > 0
                            else (f"蓝军无红雷（黄警 {warn_cnt} 项），可按节奏执行" if warn_cnt > 0 else "蓝军无红雷，可按节奏执行")
                        ),
                    }
                    if red_cnt > 0 and next_adv.get("bias") == "bull":
                        blue_guard["downgraded"] = True
                        next_adv["action"] = "蓝军红雷降级·仅轻仓短线"
                        next_adv["bias"] = "neutral"
                        next_adv["reason"] = (
                            f"【蓝军防雷熔断：检出{red_cnt}项红雷，降级为轻仓快进快出】"
                            + (next_adv.get("reason") or "")
                        )
            except Exception:
                pass

        trigger_prices = _calc_unified_triggers(bars, next_adv.get("support"), next_adv.get("resistance"))
        doc["next_advice"] = {
            "based_on_date": bars[-1]["date"],
            "ref_name": ref_name,
            **next_adv,
            "blue_guard": blue_guard,
            "trigger_prices": trigger_prices,
        }

        sorted_days = sorted(days_by_date.values(), key=lambda x: x["date"], reverse=True)[:60]
        doc["days"] = sorted_days
        reviewed = [d for d in sorted_days if d.get("review")]
        acc_cnt = sum(1 for d in reviewed if d["review"].get("status") == "准确")
        part_cnt = sum(1 for d in reviewed if d["review"].get("status") == "部分偏差")
        doc["stats"] = {
            "total": len(reviewed),
            "accurate": acc_cnt,
            "partial": part_cnt,
            "miss": len(reviewed) - acc_cnt - part_cnt,
            "accuracy_pct": round(acc_cnt / len(reviewed) * 100, 1) if reviewed else 0.0,
        }
        doc["updated_at"] = _now_iso()
        _write_json(rpath, doc)
        return doc
    finally:
        if own_con:
            con.close()


def run_all() -> dict:
    wl = _read_json(WATCHLIST_FILE, {"items": []}).get("items") or []
    if not DB.exists():
        return {"ok": False, "error": "db_missing"}
    con = _ro_con()
    cnt = 0
    try:
        for it in wl:
            sync_stock_review(it.get("market", "CN"), it["symbol"], it.get("name", ""), con=con)
            cnt += 1
    finally:
        con.close()
    print(f"[{_now_iso()}] kaixin_review synced {cnt} watchlist stocks", flush=True)
    return {"ok": True, "count": cnt}


if __name__ == "__main__":
    run_all()
