#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Lightweight EasyKWork-style Stock Dashboard Server for fnOS NAS.

Zero external pip dependencies (pure Python stdlib + sqlite3).
Runs read-only queries against ${STOCK_ROOT:-./data}/db/market.sqlite (~25MB RAM).
Supports:
  - /api/overview        : indices, watchlist cards, anchors, alerts, health summary
  - /api/watchlist       : GET / POST (add) / DELETE (remove) custom cards
  - /api/stock           : detail view (60d daily bars + related news)
  - /api/strategies      : GET / POST (toggle enable, toggle feishu placeholder, add custom)
  - /api/news            : filterable news feed with [政策]/[民生]/[宏观数据]/[投行观点]/联播
  - /api/futures         : all 26 futures & global leading anchors
  - /api/health          : dual_check, watchdog, news latency, replica stats
  - /api/control/pause   : toggle meta/_locks/PAUSE_ALL
"""
from __future__ import annotations

import csv
import json
import time
import os
import re
import sqlite3
import threading
import urllib.parse
import urllib.request
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import sys
from pathlib import Path

DASH_DIR = Path(__file__).resolve().parent
if str(DASH_DIR) not in sys.path:
    sys.path.insert(0, str(DASH_DIR))
import analyzer  # noqa: E402
import stock_diagnosis  # noqa: E402

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
SCRIPTS_DIR = ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import daily_kaixin_review  # noqa: E402
try:
    import premarket_playbook  # noqa: E402
except Exception:
    premarket_playbook = None
DB = ROOT / "db" / "market.sqlite"
META = ROOT / "meta"
INDEX_HTML = DASH_DIR / "index.html"
DINGPAN_HTML = DASH_DIR / "dingpan.html"

WATCHLIST_FILE = META / "dashboard_watchlist.json"
STRATEGIES_FILE = META / "dashboard_strategies.json"
STOCK_NOTES_FILE = META / "stock_notes.json"
POSITIONS_FILE = META / "watchlist_positions.json"
PLAYBOOK_FILE = META / "premarket_playbook_latest.json"
PAUSE_ALL_FLAG = META / "_locks" / "PAUSE_ALL"

CN_INDICES = [
    ("000001", "上证指数"),
    ("399001", "深证成指"),
    ("399006", "创业板指"),
    ("000300", "沪深300"),
    ("000016", "上证50"),
    ("000905", "中证500"),
    ("000852", "中证1000"),
    ("000688", "科创50"),
]

GLOBAL_MARKETS = [
    ("US", "SPX", "标普500", "隔夜美股"),
    ("US", "NASDAQ", "纳斯达克", "隔夜美股"),
    ("US", "DJI", "道琼斯", "隔夜美股"),
    ("US", "VIX", "VIX恐慌", "隔夜美股"),
    ("HK", "HSI", "恒生指数", "亚太"),
    ("JP", "Nikkei225", "日经225", "亚太"),
    ("KR", "KOSPI", "韩国KOSPI", "亚太"),
    ("EU", "EuroStoxx50", "欧洲斯托克50", "欧洲"),
    ("EU", "DAX", "德国DAX", "欧洲"),
    ("EU", "FTSE100", "英国富时100", "欧洲"),
]

FX_KEY_PAIRS = [
    ("FX", "USDCNY", "美元兑人民币"),
    ("FX", "USDCNH", "离岸人民币"),
    ("FX", "DXY", "美元指数"),
]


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


def _load_indices() -> list[dict]:
    out = []
    if not DB.exists():
        return out
    con = _ro_con()
    try:
        for sym, name in CN_INDICES:
            rows = con.execute(
                "SELECT date, close, volume, amount FROM bars_daily "
                "WHERE market='CN_INDEX' AND symbol=? ORDER BY date DESC LIMIT 15",
                (sym,),
            ).fetchall()
            if not rows:
                continue
            d, close, vol, amt = rows[0]
            prev = rows[1][1] if len(rows) > 1 and rows[1][1] else None
            pct = round((close - prev) / prev * 100, 2) if prev else None
            pct_5d = round((close - rows[5][1]) / rows[5][1] * 100, 2) if len(rows) >= 6 and rows[5][1] else None
            out.append({
                "market": "CN_INDEX",
                "symbol": sym,
                "name": name,
                "date": d,
                "close": round(float(close), 2) if close is not None else None,
                "pct_chg": pct,
                "pct_5d": pct_5d,
                "amount": amt,
                "spark": [round(float(r[1]), 2) for r in reversed(rows) if r[1] is not None],
            })
    finally:
        con.close()
    return out


_RISK_KWS = ("造假", "立案", "调查", "处罚", "警示函", "退市", "巨亏", "暴雷", "违规", "终止上市", "冻结", "违约")


def _wl_rating_and_risks(
    mkt: str,
    sym: str,
    name: str,
    pct_chg: float | None,
    spark: list[float],
    trend_ctx: dict | None,
    fund_by_code: dict,
    cninfo_items: list[dict],
    risk_news_pool: list[tuple[str, str]],
) -> dict:
    alerts: list[str] = []
    clean_name = str(name or "").split("(")[0].replace("-W", "").strip()

    if mkt == "CN":
        f = fund_by_code.get(sym) or {}
        roe = f.get("roe")
        np_yoy = f.get("np_yoy")
        if roe is not None and float(roe) < 0:
            alerts.append(f"财务提示：最新ROE为负({roe}%)，公司处于亏损状态")
        if np_yoy is not None and float(np_yoy) <= -50:
            alerts.append(f"业绩预警：净利润同比大幅下滑 {np_yoy}%")

    for a in cninfo_items:
        t = str(a.get("title") or "")
        if (a.get("symbol") == sym or (clean_name and len(clean_name) >= 2 and clean_name in (a.get("name") or ""))) and any(k in t for k in _RISK_KWS):
            alerts.append(f"公告预警：{t[:42]}")
            break

    for src, t in risk_news_pool:
        if (sym in t or (clean_name and len(clean_name) >= 2 and clean_name in t)) and any(k in t for k in _RISK_KWS):
            alerts.append(f"消息预警：{t[:42]}")
            break

    has_severe = any("公告预警" in a or "消息预警" in a or "亏损" in a for a in alerts)
    if has_severe:
        return {
            "rating": "高危回避 / 风险预警",
            "rating_level": "danger",
            "rating_reason": alerts[0],
            "risk_alerts": alerts[:3],
        }

    if mkt == "CN" and trend_ctx:
        ma_s = trend_ctx.get("ma_state") or ""
        vp_s = trend_ctx.get("vp_state") or ""
        a1 = trend_ctx.get("alpha_1d")
        a5 = trend_ctx.get("alpha_5d")
        p1 = pct_chg or 0.0
        if ma_s in ("多头排列", "站稳短均线") and ((a1 is not None and a1 >= 0) or (a5 is not None and a5 >= 1.0)):
            if p1 >= 4.0:
                rating, lvl = "持有（勿追高）", "hold"
                reason = "近期走势明显强于大盘，但今日涨幅已大，已有持仓可继续拿，未买不追高。"
            else:
                rating, lvl = "买入试错 / 偏强持有", "buy"
                reason = f"走势强于大盘（{vp_s}），资金承接较好，可逢回踩关注或持有。"
        elif ma_s == "跌破MA20偏弱" and (a5 is not None and a5 < -1.5):
            rating, lvl = "减仓 / 偏弱回避", "sell"
            reason = "近期持续跑输大盘且资金承接偏弱，建议控制仓位、等走稳再说。"
        else:
            rating, lvl = "观望等待", "watch"
            reason = "目前处于区间震荡、方向尚未明确，先多看少动，等放量转强信号。"
    else:
        pct_win = round((spark[-1] - spark[0]) / spark[0] * 100, 2) if (len(spark) >= 2 and spark[0]) else (pct_chg or 0.0)
        if pct_win >= 3.0 and (pct_chg or 0.0) > -2.5:
            rating, lvl = "持有 / 偏强观察", "buy"
            reason = f"近几日累计走势稳健向上（{pct_win:+.1f}%），可顺势持有观察。"
        elif pct_win <= -5.0:
            rating, lvl = "减仓 / 偏弱回避", "sell"
            reason = f"近几日累计回撤较大（{pct_win:+.1f}%），短线承接偏弱，注意防守。"
        else:
            rating, lvl = "观望等待", "watch"
            reason = f"近期维持震荡整理（区间{pct_win:+.1f}%），暂不急于操作。"

    if alerts:
        reason = alerts[0] + "；" + reason
    return {"rating": rating, "rating_level": lvl, "rating_reason": reason, "risk_alerts": alerts[:3]}


def _load_idx_closes_map(con: sqlite3.Connection | None) -> dict[str, list[float]]:
    out: dict[str, list[float]] = {"CN": [], "HK": [], "US": []}
    if con is None:
        return out
    refs = [("CN", "CN_INDEX", "000001"), ("HK", "HK", "HSI"), ("US", "US", "SPX")]
    for key, mkt, sym in refs:
        try:
            rows = con.execute(
                "SELECT close FROM bars_daily WHERE market=? AND symbol=? AND close IS NOT NULL "
                "ORDER BY date DESC LIMIT 65",
                (mkt, sym),
            ).fetchall()
            out[key] = [float(r[0]) for r in rows if r[0] is not None]
        except Exception:
            out[key] = []
    return out


def _wl_mid_rating(
    mkt: str,
    sym: str,
    closes_desc: list[float],
    idx_closes_desc: list[float],
    fund_by_code: dict,
    alerts: list[str],
    has_severe: bool,
) -> dict:
    """Compute mid-term (few weeks ~ 3 months) plain-language trend judgment."""
    if len(closes_desc) < 20:
        if has_severe:
            return {
                "mid_rating": "中线回避 / 风险预警",
                "mid_level": "danger",
                "mid_reason": alerts[0] if alerts else "存在重大风险预警，中线回避。",
                "mid_metrics": {"pct_20d": None, "pct_60d": None, "alpha_20d": None, "dist_ma60": None, "ma20": None, "ma60": None},
            }
        return {
            "mid_rating": "数据积累中 / 暂先观望",
            "mid_level": "watch",
            "mid_reason": "历史日线数据不足 20 个交易日，暂先观望等待趋势明朗。",
            "mid_metrics": {"pct_20d": None, "pct_60d": None, "alpha_20d": None, "dist_ma60": None, "ma20": None, "ma60": None},
        }

    cur = closes_desc[0]
    ma20 = sum(closes_desc[:20]) / 20.0
    ma60_n = min(60, len(closes_desc))
    ma60 = (sum(closes_desc[:ma60_n]) / ma60_n) if ma60_n >= 40 else None

    pct_20d = round((cur - closes_desc[20]) / closes_desc[20] * 100.0, 2) if (len(closes_desc) >= 21 and closes_desc[20]) else None
    pct_60d = round((cur - closes_desc[ma60_n - 1]) / closes_desc[ma60_n - 1] * 100.0, 2) if (ma60_n >= 40 and closes_desc[ma60_n - 1]) else None

    ma20_slope = None
    if len(closes_desc) >= 25:
        ma20_prev = sum(closes_desc[5:25]) / 20.0
        if ma20_prev:
            ma20_slope = round((ma20 - ma20_prev) / ma20_prev * 100.0, 2)

    alpha_20d = None
    if pct_20d is not None and len(idx_closes_desc) >= 21 and idx_closes_desc[20]:
        idx_pct_20d = (idx_closes_desc[0] - idx_closes_desc[20]) / idx_closes_desc[20] * 100.0
        alpha_20d = round(pct_20d - idx_pct_20d, 2)

    dist_ma60 = round((cur - ma60) / ma60 * 100.0, 2) if (ma60 and ma60 > 0) else None

    p20_txt = f"{pct_20d:+.1f}%" if pct_20d is not None else "--"
    p60_txt = f"{pct_60d:+.1f}%" if pct_60d is not None else "--"
    alpha_txt = f"，{'跑赢' if alpha_20d >= 0 else '跑输'}参考指数 {abs(alpha_20d):.1f}%" if alpha_20d is not None else ""

    if has_severe:
        mid_rating, mid_level = "中线回避 / 风险预警", "danger"
        mid_reason = alerts[0] if alerts else "存在重大风险预警，中线回避。"
    elif (
        ma60 is not None
        and cur > ma20
        and cur > ma60
        and ma20 >= ma60 * 0.99
        and (pct_20d is None or pct_20d > -2.0)
        and (ma20_slope is None or ma20_slope >= -0.5)
    ):
        if (dist_ma60 is not None and dist_ma60 >= 18.0) or (pct_20d is not None and pct_20d >= 20.0):
            mid_rating, mid_level = "趋势走强（勿追高）", "hold"
            mid_reason = f"近1~3个月趋势持续向上（近1月{p20_txt}），目前离中期均价偏高，有底仓可拿着，加仓等回踩。"
        else:
            mid_rating, mid_level = "趋势向好 / 中线持有", "buy"
            mid_reason = f"近1~3个月重心稳步抬升（近1月{p20_txt}{alpha_txt}），中期趋势占优，适合顺势持有或回踩关注。"
    elif ma60 is not None and cur >= ma20 and cur < ma60:
        mid_rating, mid_level = "底部修复 / 观察转强", "watch"
        mid_reason = f"近期从低位企稳反弹（近1月{p20_txt}），但上方仍有前期套牢压力，先观察能否持续站稳。"
    elif (
        ma60 is not None
        and cur < ma20
        and cur < ma60
        and (
            (pct_20d is not None and pct_20d <= -3.0)
            or (pct_60d is not None and pct_60d <= -8.0)
            or (ma20 < ma60 * 0.98)
        )
    ):
        mid_rating, mid_level = "中期偏弱 / 谨慎防守", "sell"
        mid_reason = f"近1~3个月重心持续下移（近1月{p20_txt}，近3月{p60_txt}），中期还没走出弱势，先控仓别急着重仓抄底。"
    else:
        mid_rating, mid_level = "区间震荡 / 中线观望", "watch"
        mid_reason = f"近1~3个月整体在区间里反复拉锯（近1月{p20_txt}），中期方向还不明确，耐心等突破或回踩。"

    if not has_severe and mkt == "CN":
        f = fund_by_code.get(sym) or {}
        np_yoy = _safe_pos_float(f.get("np_yoy"))
        if np_yoy is not None:
            if np_yoy <= -50:
                if mid_level == "buy":
                    mid_level = "watch"
                    mid_rating = "基本面承压 / 谨慎观察"
                mid_reason = f"业绩大幅下滑（同比{np_yoy:+.1f}%）；" + mid_reason
            elif np_yoy >= 20 and mid_level in ("buy", "hold"):
                mid_reason += "（最新业绩增速较好）"

    return {
        "mid_rating": mid_rating,
        "mid_level": mid_level,
        "mid_reason": mid_reason,
        "mid_metrics": {
            "pct_20d": pct_20d,
            "pct_60d": pct_60d,
            "alpha_20d": alpha_20d,
            "dist_ma60": dist_ma60,
            "ma20": round(ma20, 3),
            "ma60": round(ma60, 3) if ma60 is not None else None,
        },
    }


def _wl_long_rating(
    mkt: str,
    sym: str,
    cur_close: float | None,
    closes_250_desc: list[float],
    fund_by_code: dict,
    alerts: list[str],
    has_severe: bool,
) -> dict:
    """Compute long-term (quarter ~ 3 years) fundamental + 1Y valuation/position judgment."""
    cur = _safe_pos_float(cur_close)
    high_1y = round(max(closes_250_desc), 3) if closes_250_desc else None
    low_1y = round(min(closes_250_desc), 3) if closes_250_desc else None
    pct_250d = None
    if len(closes_250_desc) >= 60 and closes_250_desc[-1] and cur is not None:
        pct_250d = round((cur - closes_250_desc[-1]) / closes_250_desc[-1] * 100.0, 2)
    pos_1y_pct = None
    if cur is not None and high_1y is not None and low_1y is not None and high_1y > low_1y:
        pos_1y_pct = round((cur - low_1y) / (high_1y - low_1y) * 100.0, 1)

    f = (fund_by_code.get(sym) or {}) if mkt == "CN" else {}
    pe_lyr = _safe_pos_float(f.get("pe_lyr"))
    ps = _safe_pos_float(f.get("ps"))
    roe = _safe_pos_float(f.get("roe"))
    rev_yoy = _safe_pos_float(f.get("rev_yoy"))
    np_yoy = _safe_pos_float(f.get("np_yoy"))
    net_margin = _safe_pos_float(f.get("net_margin"))
    mkt_cap_yi = _safe_pos_float(f.get("mkt_cap_yi"))
    stat_date = f.get("stat_date")
    has_fund = bool(f) and any(x is not None for x in (pe_lyr, roe, rev_yoy, np_yoy))

    metrics = {
        "pe_lyr": round(pe_lyr, 2) if pe_lyr is not None else None,
        "ps": round(ps, 2) if ps is not None else None,
        "roe": round(roe, 2) if roe is not None else None,
        "rev_yoy": round(rev_yoy, 2) if rev_yoy is not None else None,
        "np_yoy": round(np_yoy, 2) if np_yoy is not None else None,
        "net_margin": round(net_margin, 2) if net_margin is not None else None,
        "mkt_cap_yi": round(mkt_cap_yi, 1) if mkt_cap_yi is not None else None,
        "stat_date": stat_date,
        "pos_1y_pct": pos_1y_pct,
        "pct_250d": pct_250d,
        "high_1y": high_1y,
        "low_1y": low_1y,
        "has_fund": has_fund,
    }

    if has_severe:
        return {
            "long_rating": "长线回避 / 风险预警",
            "long_level": "danger",
            "long_reason": alerts[0] if alerts else "触发重大风险预警或亏损，长线暂不考虑底仓。",
            "long_metrics": metrics,
        }

    if mkt == "CN" and has_fund:
        if roe is not None and roe < 0:
            rating, lvl = "长线回避 / 亏损预警", "danger"
            reason = f"最新净资产收益率为负（{roe:.2f}%），公司盈利承压处于亏损状态，长线需回避等扭亏。"
        elif np_yoy is not None and np_yoy <= -20:
            rating, lvl = "业绩承压 / 等待拐点", "sell"
            pe_txt = f"，市盈率约{pe_lyr:.1f}倍" if pe_lyr is not None and pe_lyr > 0 else ""
            reason = f"最新净利润同比下滑 {np_yoy:.1f}%{pe_txt}，长线先看下一季报盈利能否企稳止跌。"
        elif (pe_lyr is not None and pe_lyr > 50) or (pos_1y_pct is not None and pos_1y_pct >= 85):
            rating, lvl = "估值偏高 / 谨慎追高", "hold"
            parts = []
            if pe_lyr is not None and pe_lyr > 50:
                parts.append(f"市盈率偏高（{pe_lyr:.1f}倍）")
            if pos_1y_pct is not None and pos_1y_pct >= 85:
                parts.append(f"股价处在近1年 {pos_1y_pct:.0f}% 高位")
            reason = "、".join(parts) + "，长线已有底仓可拿，新加仓建议等估值回调消化。"
        elif (roe is not None and roe > 0) and (
            (np_yoy is not None and np_yoy >= 10) or (rev_yoy is not None and rev_yoy >= 10)
        ) and (pe_lyr is None or (0 < pe_lyr <= 35)):
            rating, lvl = "质优成长 / 逢低关注", "buy"
            pe_txt = f"，市盈率 {pe_lyr:.1f} 倍" if pe_lyr is not None and pe_lyr > 0 else ""
            g_txt = f"净利同比 {np_yoy:+.1f}%" if np_yoy is not None else f"营收同比 {rev_yoy:+.1f}%"
            reason = f"盈利稳健（{g_txt}{pe_txt}），估值与业绩匹配度较好，适合作为中长线观察底仓。"
        else:
            rating, lvl = "基本面平稳 / 估值中性", "watch"
            pe_txt = f"市盈率 {pe_lyr:.1f} 倍、" if pe_lyr is not None and pe_lyr > 0 else ""
            pos_txt = f"近1年水位 {pos_1y_pct:.0f}%" if pos_1y_pct is not None else "估值处于合理区"
            reason = f"{pe_txt}{pos_txt}，经营和业绩表现中规中矩，适合跟踪季报变化。"
    else:
        # HK / US or CN stocks without fundamentals snapshot: evaluate by 1Y price watermark
        if pos_1y_pct is None:
            rating, lvl = "数据积累中 / 待补财报", "watch"
            reason = "暂无足够年度行情或财报快照，建议先看详情页里的公告与业绩新闻。"
        elif pos_1y_pct <= 25:
            rating, lvl = "低位区间 / 逢低观察", "buy"
            p1y = f"（近1年{pct_250d:+.1f}%）" if pct_250d is not None else ""
            reason = f"股价处于近1年 {pos_1y_pct:.0f}% 偏低水位{p1y}；暂无自动财报评分，结合详情公告判断是否错杀。"
        elif pos_1y_pct >= 85:
            rating, lvl = "高位区间 / 谨慎追高", "hold"
            p1y = f"（近1年{pct_250d:+.1f}%）" if pct_250d is not None else ""
            reason = f"股价处于近1年 {pos_1y_pct:.0f}% 偏高水位{p1y}；长线新加仓注意控制追高风险。"
        elif pct_250d is not None and pct_250d <= -20 and pos_1y_pct < 50:
            rating, lvl = "长线偏弱 / 等待企稳", "sell"
            reason = f"近1年累计回撤较大（{pct_250d:+.1f}%，水位 {pos_1y_pct:.0f}%），建议结合季报确认基本面是否拐头。"
        else:
            rating, lvl = "中位震荡 / 结合财报看", "watch"
            p1y = f"（近1年{pct_250d:+.1f}%）" if pct_250d is not None else ""
            reason = f"处于近1年 {pos_1y_pct:.0f}% 中间水位{p1y}；暂无自动财报评分，重点留意详情页财报与行业消息。"

    return {
        "long_rating": rating,
        "long_level": lvl,
        "long_reason": reason,
        "long_metrics": metrics,
    }


def _safe_pos_float(val) -> float | None:
    try:
        if val is None or val == "":
            return None
        num = float(val)
        return num if num == num else None
    except Exception:
        return None


def _clean_pos_lots(raw_lots) -> list[dict]:
    clean: list[dict] = []
    if not isinstance(raw_lots, list):
        return clean
    for item in raw_lots[:100]:
        if not isinstance(item, dict):
            continue
        p = _safe_pos_float(item.get("price"))
        s = _safe_pos_float(item.get("shares"))
        if p is None or s is None or p <= 0 or s <= 0:
            continue
        clean.append({
            "price": round(p, 4),
            "shares": round(s, 4),
            "date": str(item.get("date") or "").strip()[:10],
            "note": str(item.get("note") or "").strip()[:60],
        })
    return clean


def _compute_position(pos: dict | None, close_price: float | None, market: str) -> dict | None:
    if not isinstance(pos, dict) or not pos:
        return None
    m = str(market or "CN").upper()
    currency = {"CN": "¥", "HK": "HK$", "US": "$"}.get(m, "¥")
    mode = "lots" if pos.get("mode") == "lots" else "direct"
    clean_lots = _clean_pos_lots(pos.get("lots") or [])

    if mode == "lots":
        if not clean_lots:
            return None
        total_shares = sum(x["shares"] for x in clean_lots)
        total_cost = sum(x["price"] * x["shares"] for x in clean_lots)
        if total_shares <= 0 or total_cost <= 0:
            return None
        avg_cost = total_cost / total_shares
    else:
        cp = _safe_pos_float(pos.get("cost_price"))
        sh = _safe_pos_float(pos.get("shares"))
        if cp is None or sh is None or cp <= 0 or sh <= 0:
            return None
        avg_cost = cp
        total_shares = sh
        total_cost = avg_cost * total_shares

    cost_value = round(total_cost, 2)
    cur_close = _safe_pos_float(close_price)
    if cur_close is not None and avg_cost > 0:
        market_value = round(cur_close * total_shares, 2)
        pnl_amount = round((cur_close - avg_cost) * total_shares, 2)
        pnl_pct = round((cur_close - avg_cost) / avg_cost * 100.0, 2)
    else:
        market_value = None
        pnl_amount = None
        pnl_pct = None

    return {
        "mode": mode,
        "cost_price": round(avg_cost, 4),
        "shares": round(total_shares, 4),
        "lots": clean_lots,
        "lot_count": len(clean_lots),
        "currency": currency,
        "cost_value": cost_value,
        "market_value": market_value,
        "pnl_amount": pnl_amount,
        "pnl_pct": pnl_pct,
        "updated_at": pos.get("updated_at"),
    }


def _load_idx_bear_map(con: sqlite3.Connection | None) -> dict[str, bool]:
    out = {"CN": False, "HK": False, "US": False}
    if con is None:
        return out
    refs = [("CN", "CN_INDEX", "000300"), ("HK", "HK", "HSI"), ("US", "US", "SPX")]
    for key, mkt, sym in refs:
        try:
            rows = con.execute(
                "SELECT close FROM bars_daily WHERE market=? AND symbol=? AND close IS NOT NULL "
                "ORDER BY date DESC LIMIT 62",
                (mkt, sym),
            ).fetchall()
            cs = [float(r[0]) for r in rows if r[0] is not None]
            if len(cs) >= 60:
                ma20 = sum(cs[:20]) / 20.0
                ma60 = sum(cs[:60]) / 60.0
                out[key] = (cs[0] < ma20) and (cs[0] < ma60)
        except Exception:
            pass
    return out


def _extract_risk_alerts(
    mkt: str,
    sym: str,
    name: str,
    fund_by_code: dict,
    cninfo_items: list[dict],
    risk_news_pool: list[tuple[str, str]],
) -> tuple[list[str], bool]:
    alerts: list[str] = []
    clean_name = str(name or "").split("(")[0].replace("-W", "").strip()
    if mkt == "CN":
        f = fund_by_code.get(sym) or {}
        roe = f.get("roe")
        np_yoy = f.get("np_yoy")
        if roe is not None and float(roe) < 0:
            alerts.append(f"财务提示：最新ROE为负({roe}%)，公司处于亏损状态")
        if np_yoy is not None and float(np_yoy) <= -50:
            alerts.append(f"业绩预警：净利润同比大幅下滑 {np_yoy}%")
    for a in cninfo_items:
        t = str(a.get("title") or "")
        if (a.get("symbol") == sym or (clean_name and len(clean_name) >= 2 and clean_name in (a.get("name") or ""))) and any(k in t for k in _RISK_KWS):
            alerts.append(f"公告预警：{t[:42]}")
            break
    for src, t in risk_news_pool:
        if (sym in t or (clean_name and len(clean_name) >= 2 and clean_name in t)) and any(k in t for k in _RISK_KWS):
            alerts.append(f"消息预警：{t[:42]}")
            break
    has_severe = any("公告预警" in a or "消息预警" in a or "亏损" in a for a in alerts)
    return alerts, has_severe


def _get_market_breadth() -> dict:
    if not DB.exists():
        return {"ok": False, "error": "数据库未就绪"}
    fund_doc = _read_json(META / "fundamentals_latest.json", {})
    fund_codes = list((fund_doc.get("by_code") or {}).keys())
    con = _ro_con()
    try:
        return stock_diagnosis.compute_market_breadth(con, fund_codes)
    finally:
        con.close()


def _enrich_watchlist(items: list[dict]) -> list[dict]:
    out = []
    con = _ro_con() if DB.exists() else None
    fund_doc = _read_json(META / "fundamentals_latest.json", {})
    fund_by_code = fund_doc.get("by_code") or {}
    cninfo_items = (_read_json(META / "cninfo_latest.json", {})).get("items") or []
    notes_doc = _read_json(STOCK_NOTES_FILE, {})
    positions_doc = _read_json(POSITIONS_FILE, {})
    pb_doc = _read_json(PLAYBOOK_FILE, {})
    pb_by_key = {
        f"{str(s.get('market') or 'CN').upper()}:{str(s.get('symbol') or '').upper()}": s
        for s in (pb_doc.get("stocks") or [])
        if s.get("symbol")
    }
    idx_closes_map = _load_idx_closes_map(con)
    idx_bear_map = _load_idx_bear_map(con)
    risk_news_pool: list[tuple[str, str]] = []
    if con is not None:
        try:
            risk_news_pool = con.execute(
                "SELECT source, title FROM news WHERE id > COALESCE((SELECT MAX(id) - 1500 FROM news), 0) "
                "ORDER BY id DESC LIMIT 500"
            ).fetchall()
        except Exception:
            risk_news_pool = []
    try:
        for it in items:
            m = str(it.get("market") or "CN").upper()
            sym = str(it.get("symbol") or "").strip().upper()
            rec = {
                "market": m,
                "symbol": sym,
                "name": it.get("name") or sym,
                "note": it.get("note") or "",
                "dingpan": bool(it.get("dingpan", False)),
                "date": None,
                "close": None,
                "pct_chg": None,
                "spark": [],
            }
            pb_hit = pb_by_key.get(f"{m}:{sym}")
            if isinstance(pb_hit, dict):
                rec["playbook"] = {
                    "qualification": pb_hit.get("qualification"),
                    "qualification_label": pb_hit.get("qualification_label"),
                    "blue_guard": pb_hit.get("blue_guard"),
                    "levels": pb_hit.get("levels"),
                    "volume_rules": pb_hit.get("volume_rules"),
                    "kaixin": pb_hit.get("kaixin"),
                    "trap_watch": pb_hit.get("trap_watch"),
                    "ai_note": pb_hit.get("ai_note"),
                }
            bars_asc: list[dict] = []
            closes_250_desc: list[float] = []
            if con is not None and sym:
                rows = con.execute(
                    "SELECT date, open, high, low, close, volume, amount FROM bars_daily "
                    "WHERE market=? AND symbol=? AND close IS NOT NULL ORDER BY date DESC LIMIT 255",
                    (m, sym),
                ).fetchall()
                if rows:
                    rec["date"] = rows[0][0]
                    rec["close"] = round(float(rows[0][4]), 3) if rows[0][4] is not None else None
                    if len(rows) > 1 and rows[1][4]:
                        rec["pct_chg"] = round((rows[0][4] - rows[1][4]) / rows[1][4] * 100, 2)
                    rec["spark"] = [round(float(r[4]), 3) for r in reversed(rows[:20]) if r[4] is not None]
                    closes_250_desc = [float(r[4]) for r in rows[:250] if r[4] is not None]
                    bars_asc = [
                        {"date": r[0], "open": r[1], "high": r[2], "low": r[3], "close": float(r[4]), "volume": r[5], "amount": r[6]}
                        for r in reversed(rows)
                    ]
            # Attach cached AI summary/advice if available (zero LLM call on read)
            ai_doc = _read_json(META / "ai_details" / f"{m}_{sym}.json", {})
            if ai_doc.get("ai"):
                rec["ai_summary"] = ai_doc["ai"].get("summary")
                rec["ai_advice"] = ai_doc["ai"].get("advice")
                rec["ai_confidence"] = ai_doc["ai"].get("confidence")
                rec["ai_risk"] = ai_doc["ai"].get("risk_level")
                rec["ai_updated_at"] = ai_doc.get("updated_at")
            rec["user_note"] = notes_doc.get(f"{m}:{sym}") or ""
            rec["position"] = _compute_position(positions_doc.get(f"{m}:{sym}"), rec["close"], m)
            if con is not None and sym and m == "CN":
                rec["trend_ctx"] = _calc_stock_trend_ctx(con, m, sym)

            mkt_cap_yi = (fund_by_code.get(sym) or {}).get("mkt_cap_yi") if m == "CN" else None
            fin_diag = stock_diagnosis.compute_financial_diagnosis(m, sym, ROOT, rec["close"], mkt_cap_yi)
            if fin_diag.get("ok"):
                ss = fin_diag.get("seasonality") or {}
                rec["fin_summary"] = {
                    "ok": True,
                    "report_label": fin_diag.get("report_label"),
                    "verdict": fin_diag.get("verdict"),
                    "verdict_level": fin_diag.get("verdict_level"),
                    "red_count": fin_diag.get("red_count", 0),
                    "warn_count": fin_diag.get("warn_count", 0),
                    "resolved_count": fin_diag.get("resolved_count", 0),
                    "net_cash_ratio": (fin_diag.get("metrics") or {}).get("net_cash_ratio"),
                    "peak_q": ss.get("peak_q"),
                    "trough_q": ss.get("trough_q"),
                }
            else:
                rec["fin_summary"] = {"ok": False}

            alerts, has_severe = _extract_risk_alerts(m, sym, rec["name"], fund_by_code, cninfo_items, risk_news_pool)
            short_res, mid_res = stock_diagnosis.compute_v2_short_mid(
                m, sym, bars_asc, idx_closes_map.get(m) or [], idx_bear_map.get(m, False),
                fund_by_code, alerts, has_severe, fin_diag,
            )
            rec.update(short_res)
            rec.update(mid_res)
            long_res = _wl_long_rating(
                m, sym, rec["close"], closes_250_desc,
                fund_by_code, alerts, has_severe,
            )
            if fin_diag.get("ok") and fin_diag.get("red_count", 0) > 0 and not has_severe:
                if long_res.get("long_level") == "buy":
                    long_res["long_level"] = "watch"
                    long_res["long_rating"] = "财报有雷 / 降级观察"
                long_res["long_reason"] = f"财报检出 {fin_diag['red_count']} 项红雷；" + (long_res.get("long_reason") or "")
            rec.update(long_res)
            out.append(rec)
    finally:
        if con is not None:
            con.close()
    return out


def _load_etf_ratio_summary() -> dict:
    p = ROOT / "news" / "evidence" / "signals" / "300ETF占比_日频序列.csv"
    if not p.exists():
        return {"exists": False}
    try:
        with p.open("r", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        if not rows:
            return {"exists": False}

        def _f(row, col):
            try:
                return float(row.get(col) or 0)
            except Exception:
                return 0.0

        def _shares(row):
            return _f(row, "份额510300") + _f(row, "份额510310") + _f(row, "份额510330") + _f(row, "份额159919")

        ratios = [_f(r, "占比%") for r in rows]
        last = rows[-1]
        prev = rows[-2] if len(rows) > 1 else None
        r_last = ratios[-1]

        def _delta(n: int):
            if len(rows) <= n:
                return None, None, None
            base = rows[-(n + 1)]
            dr = round(r_last - ratios[-(n + 1)], 4)
            da = round(_f(last, "分子亿元") - _f(base, "分子亿元"), 2)
            ds = round(_shares(last) - _shares(base), 2)
            return dr, da, ds

        d5, a5, s5 = _delta(5)
        d20, a20, s20 = _delta(20)
        d60, a60, s60 = _delta(60)

        w252 = ratios[-252:] if len(ratios) >= 252 else ratios
        pct252 = round(sum(1 for x in w252 if x <= r_last) / len(w252) * 100.0, 1)

        # Trend verdict (core focus: trend + real share change, NOT raw absolute number)
        if d20 is not None and d20 >= 0.03 and (s20 is None or s20 > 0):
            trend_label, trend_level = "趋势上行（份额实质增持倾向）", "buy"
        elif d20 is not None and d20 > 0.005:
            trend_label, trend_level = "趋势温和抬升", "buy"
        elif d20 is not None and d20 <= -0.02:
            trend_label, trend_level = "趋势回落（份额减少倾向）", "sell"
        else:
            trend_label, trend_level = "趋势横盘拉锯", "mid"

        return {
            "exists": True,
            "date": last.get("日期"),
            "ratio_pct": last.get("占比%"),
            "aum_yi": last.get("分子亿元"),
            "shares_total_yi": round(_shares(last), 2),
            "prev_date": prev.get("日期") if prev else None,
            "prev_ratio_pct": prev.get("占比%") if prev else None,
            "delta_5d": d5, "aum_5d": a5, "shares_5d": s5,
            "delta_20d": d20, "aum_20d": a20, "shares_20d": s20,
            "delta_60d": d60, "aum_60d": a60, "shares_60d": s60,
            "pct_252d": pct252,
            "trend_label": trend_label,
            "trend_level": trend_level,
            "note": "核心看趋势与份额变动（区分真申购 vs 净值涨跌）；占比≠国家队实锤",
            "series": [{"d": r.get("日期"), "v": _f(r, "占比%")} for r in rows[-60:]],
        }
    except Exception as e:
        return {"exists": False, "error": str(e)}


def _load_overlap_summary() -> dict:
    md = META / "equity_bond_overlap_alerts.md"
    if not md.exists():
        return {"exists": False}
    txt = md.read_text(encoding="utf-8", errors="replace")
    lines = [ln.strip() for ln in txt.splitlines() if ln.strip()]
    updated = next((ln for ln in lines if ln.startswith("更新：")), "")
    current = next((ln for ln in lines if "当前告警" in ln), "")
    return {"exists": True, "updated": updated, "current": current, "preview": "\n".join(lines[:12])}


def _load_news(tag: str = "", q: str = "", limit: int = 60) -> dict:
    if not DB.exists():
        return {"items": [], "counts": {}}
    limit = max(1, min(200, limit))
    con = _ro_con()
    try:
        where = ["published_at GLOB '[0-9][0-9][0-9][0-9]-*'"]
        params: list = []
        if tag:
            if tag == "联播":
                where.append("source LIKE '%联播%'")
            else:
                where.append("title LIKE ?")
                params.append(f"%{tag}%")
        if q:
            where.append("(title LIKE ? OR body LIKE ?)")
            params.extend([f"%{q}%", f"%{q}%"])
        sql = (
            "SELECT id, source, tier, category, published_at, title, body, url, fetched_at "
            f"FROM news WHERE {' AND '.join(where)} "
            "ORDER BY published_at DESC LIMIT ?"
        )
        rows = con.execute(sql, (*params, limit)).fetchall()
        items = []
        for r in rows:
            src, pa, title, body, fa = r[1], r[4], r[5] or "", r[6] or "", r[8] or ""
            tags = []
            m = re.match(r"^\[([^\]]+)\]\s*", title)
            if m:
                tags = [t for t in m.group(1).split("·") if t]
            if "联播" in (src or "") and "联播" not in tags:
                tags.insert(0, "联播")
            lag_sec = None
            try:
                if pa and fa:
                    dt_p = datetime.fromisoformat(pa)
                    dt_f = datetime.fromisoformat(fa)
                    diff = (dt_f - dt_p).total_seconds()
                    if 0 <= diff <= 86400 * 3:
                        lag_sec = round(diff, 0)
            except Exception:
                pass
            items.append({
                "id": r[0],
                "source": src,
                "tier": r[2],
                "category": r[3],
                "published_at": pa,
                "title": re.sub(r"^\[[^\]]+\]\s*", "", title),
                "raw_title": title,
                "body": body[:400],
                "url": r[7],
                "fetched_at": fa,
                "tags": tags,
                "latency_sec": lag_sec,
            })
        counts = {}
        for k, clause in (
            ("all", "1=1"),
            ("政策", "title LIKE '%政策%'"),
            ("民生", "title LIKE '%民生%'"),
            ("宏观数据", "title LIKE '%宏观数据%'"),
            ("投行观点", "title LIKE '%投行观点%'"),
            ("联播", "source LIKE '%联播%'"),
        ):
            counts[k] = con.execute(f"SELECT COUNT(1) FROM news WHERE {clause}").fetchone()[0]
        return {"items": items, "counts": counts}
    finally:
        con.close()


def _normalize_symbol(raw_symbol: str, raw_market: str = "") -> tuple[str, str]:
    s = (raw_symbol or "").strip().upper()
    m = (raw_market or "").strip().upper()
    if m in ("CN", "CN_INDEX", "CN_SECTOR", "CN_ETF", "US", "HK", "JP", "KR", "EU", "FX", "FUT_CN", "FUT_GL"):
        if m == "HK":
            s = s.replace("HK.", "").replace(".HK", "").replace("HK", "").zfill(5)
        return m, s
    if s.isdigit() and len(s) == 6:
        return "CN", s
    if s.startswith("HK") and s[2:].isdigit():
        return "HK", s[2:].zfill(5)
    if s.endswith(".HK") and s[:-3].isdigit():
        return "HK", s[:-3].zfill(5)
    return "US", s


def _lookup_stock_detail(market: str, symbol: str) -> dict:
    market, symbol = _normalize_symbol(symbol, market)
    res: dict = {"market": market, "symbol": symbol, "bars": [], "stats": {}, "indicators": {}, "ai": None, "news": []}
    if not DB.exists():
        return res
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT date, open, high, low, close, volume, amount, source "
            "FROM bars_daily WHERE market=? AND symbol=? ORDER BY date DESC LIMIT 90",
            (market, symbol),
        ).fetchall()
        bars = [
            {
                "date": r[0], "open": r[1], "high": r[2], "low": r[3],
                "close": r[4], "volume": r[5], "amount": r[6], "source": r[7],
            }
            for r in reversed(rows)
        ]
        res["bars"] = bars[-60:]
        if bars:
            closes = [float(b["close"]) for b in bars[-60:] if b["close"] is not None]
            last = bars[-1]
            prev = bars[-2] if len(bars) > 1 else None
            pct = round((last["close"] - prev["close"]) / prev["close"] * 100, 2) if (prev and prev["close"]) else None
            res["stats"] = {
                "latest_date": last["date"],
                "latest_close": last["close"],
                "pct_chg": pct,
                "high_60d": round(max(closes), 3) if closes else None,
                "low_60d": round(min(closes), 3) if closes else None,
                "source": last["source"],
                "count": len(res["bars"]),
            }
            res["indicators"] = analyzer.compute_indicators(bars)
        cached = _read_json(META / "ai_details" / f"{market}_{symbol}.json", {})
        if cached.get("ai"):
            res["ai"] = cached["ai"]
            res["ai_updated_at"] = cached.get("updated_at")
            res["ai_model"] = cached.get("model")
        res["ai_usage"] = analyzer.get_usage()
        # Tencent-style info hub: announcements/reports + industry news (exclude research reports)
        wl_doc = _read_json(WATCHLIST_FILE, {"items": []})
        wl_name = next((str(x.get("name") or "").split("(")[0].replace("-W", "") for x in (wl_doc.get("items") or []) if x.get("symbol") == symbol), "")
        skip_rp = ("研报", "目标价", "维持买入", "增持评级", "买入评级", "首次覆盖", "推荐评级")
        nrows = con.execute(
            "SELECT source, published_at, title, url FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - 2000 FROM news), 0) "
            "AND (title LIKE ? OR body LIKE ?" + (" OR title LIKE ?" if wl_name else "") + ") "
            "ORDER BY published_at DESC LIMIT 30",
            (f"%{symbol}%", f"%{symbol}%", f"%{wl_name}%") if wl_name else (f"%{symbol}%", f"%{symbol}%"),
        ).fetchall()
        clean_news = [
            {"source": r[0], "published_at": r[1], "title": r[2], "url": r[3]}
            for r in nrows
            if not any(k in (r[2] or "") for k in skip_rp)
        ]
        res["news"] = clean_news[:12]

        cninfo_doc = _read_json(META / "cninfo_latest.json", {})
        ann_items = [
            {"title": a.get("title"), "published_at": a.get("published_at"), "url": a.get("url"), "tag": a.get("tag") or "公告"}
            for a in (cninfo_doc.get("items") or [])
            if a.get("symbol") == symbol or (wl_name and wl_name in (a.get("name") or ""))
        ]
        for n in clean_news:
            t = n.get("title") or ""
            if any(k in t for k in ("年报", "季报", "财报", "业绩", "分红", "公告", "预增", "预减")):
                if not any(x["title"] == t for x in ann_items):
                    ann_items.append({"title": t, "published_at": n.get("published_at"), "url": n.get("url"), "tag": "财报/公告"})

        wl_graph_all = _read_json(META / "watchlist_graph.json", {})
        g_info = wl_graph_all.get(f"{market}:{symbol}") or {}
        sec_kws = [k for k in ((g_info.get("dims") or {}).get("sector") or []) if len(k) >= 2][:4]
        ind_news = []
        if sec_kws:
            recent_pool = con.execute(
                "SELECT source, published_at, title, url FROM news "
                "WHERE id > COALESCE((SELECT MAX(id) - 1500 FROM news), 0) ORDER BY id DESC LIMIT 400"
            ).fetchall()
            for src, pub, t, url in recent_pool:
                if not t or any(k in t for k in skip_rp):
                    continue
                if any(kw in t for kw in sec_kws):
                    ind_news.append({"source": src, "published_at": pub, "title": t, "url": url})
                    if len(ind_news) >= 10:
                        break
        res["info_hub"] = {
            "announcements": ann_items[:12],
            "industry_news": ind_news,
            "sector_kws": sec_kws,
        }
        if market == "CN":
            fund_doc = _read_json(META / "fundamentals_latest.json", {})
            by_code = fund_doc.get("by_code") or {}
            frec = by_code.get(symbol)
            if frec:
                res["fundamentals"] = {**frec, "source": fund_doc.get("source") or "zzshare"}
            # Attach 6D peer comparison table (zero extra API cost, uses local DB + fundamentals snapshot)
            wl_graph = _read_json(META / "watchlist_graph.json", {})
            g_entry = wl_graph.get(f"CN:{symbol}") or {}
            dims = g_entry.get("dims") or {}
            comp = dims.get("competition") or {}
            sub = dims.get("substitution") or {}
            peer_list = comp.get("peer_list") or []
            if peer_list:
                self_pct1 = (res.get("stats") or {}).get("pct_chg")
                self_pct20 = None
                if len(bars) >= 21 and bars[-21].get("close"):
                    self_pct20 = round((bars[-1]["close"] - bars[-21]["close"]) / bars[-21]["close"] * 100, 2)
                def _build_peer(sym_p: str, name_p: str, role_p: str, is_self: bool = False) -> dict:
                    prows = con.execute(
                        "SELECT date, close FROM bars_daily WHERE market='CN' AND symbol=? ORDER BY date DESC LIMIT 22",
                        (sym_p,),
                    ).fetchall()
                    cl = round(float(prows[0][1]), 2) if prows and prows[0][1] is not None else None
                    p1 = round((prows[0][1] - prows[1][1]) / prows[1][1] * 100, 2) if (len(prows) >= 2 and prows[1][1]) else None
                    p20 = round((prows[0][1] - prows[20][1]) / prows[20][1] * 100, 2) if (len(prows) >= 21 and prows[20][1]) else None
                    pf = by_code.get(sym_p) or {}
                    rel = "本股"
                    if not is_self:
                        tags = []
                        if p20 is not None and self_pct20 is not None:
                            diff20 = round(p20 - self_pct20, 2)
                            tags.append(f"近1月{'强于本股' if diff20>2 else ('弱于本股' if diff20<-2 else '同步')}({diff20:+.1f}%)")
                        if pf.get("rev_yoy") is not None and (frec or {}).get("rev_yoy") is not None:
                            if pf["rev_yoy"] > frec["rev_yoy"] + 3:
                                tags.append("增速更快")
                            elif pf["rev_yoy"] < frec["rev_yoy"] - 3:
                                tags.append("增速较慢")
                        rel = " · ".join(tags) or "同业对照"
                    return {
                        "symbol": sym_p, "name": name_p, "role": role_p, "is_self": is_self,
                        "close": cl, "pct_1d": p1, "pct_20d": p20,
                        "pe_lyr": pf.get("pe_lyr"), "ps": pf.get("ps"),
                        "roe": pf.get("roe"), "rev_yoy": pf.get("rev_yoy"),
                        "np_yoy": pf.get("np_yoy"), "mkt_cap_yi": pf.get("mkt_cap_yi"),
                        "rel_note": rel,
                    }
                peers = [_build_peer(symbol, g_entry.get("name") or symbol, "本股", is_self=True)]
                for p in peer_list[:5]:
                    psym = str(p.get("symbol") or "").strip()
                    if psym and psym != symbol:
                        peers.append(_build_peer(psym, p.get("name") or psym, p.get("role") or "竞对"))
                res["peer_analysis"] = {
                    "note": comp.get("note") or "",
                    "sub_note": sub.get("note") or "",
                    "business": g_entry.get("business") or "",
                    "valuation_ruler": g_entry.get("valuation_ruler") or "",
                    "risk_signals": g_entry.get("risk_signals") or [],
                    "peers": peers,
                }
        if market == "CN":
            res["trend_ctx"] = _calc_stock_trend_ctx(con, market, symbol)
        notes_doc = _read_json(STOCK_NOTES_FILE, {})
        res["user_note"] = notes_doc.get(f"{market}:{symbol}") or ""
        positions_doc = _read_json(POSITIONS_FILE, {})
        latest_close = (res.get("stats") or {}).get("latest_close")
        res["position"] = _compute_position(positions_doc.get(f"{market}:{symbol}"), latest_close, market)

        # Unified V2 short/mid/long + Financial Deep Diagnosis + 5-Factor & 4 Tomorrow Trigger Prices
        fund_doc_d = _read_json(META / "fundamentals_latest.json", {})
        fund_by_code_d = fund_doc_d.get("by_code") or {}
        cninfo_items_d = (cninfo_doc or {}).get("items") or []
        try:
            risk_pool_d = con.execute(
                "SELECT source, title FROM news WHERE id > COALESCE((SELECT MAX(id) - 1500 FROM news), 0) "
                "ORDER BY id DESC LIMIT 500"
            ).fetchall()
        except Exception:
            risk_pool_d = []
        idx_map_d = _load_idx_closes_map(con)
        idx_bear_d = _load_idx_bear_map(con)
        try:
            r260_d = con.execute(
                "SELECT date, open, high, low, close, volume, amount FROM bars_daily "
                "WHERE market=? AND symbol=? AND close IS NOT NULL ORDER BY date DESC LIMIT 260",
                (market, symbol),
            ).fetchall()
            bars_260_asc = [
                {"date": r[0], "open": r[1], "high": r[2], "low": r[3], "close": float(r[4]), "volume": r[5], "amount": r[6]}
                for r in reversed(r260_d)
            ]
            closes_250_d = [float(r[4]) for r in r260_d[:250] if r[4] is not None]
        except Exception:
            bars_260_asc = bars
            closes_250_d = [float(b["close"]) for b in reversed(bars) if b.get("close") is not None]

        mkt_cap_d = (fund_by_code_d.get(symbol) or {}).get("mkt_cap_yi") if market == "CN" else None
        fin_diag_d = stock_diagnosis.compute_financial_diagnosis(market, symbol, ROOT, latest_close, mkt_cap_d)
        res["financial_diag"] = fin_diag_d

        alerts_d, has_sev_d = _extract_risk_alerts(market, symbol, wl_name or symbol, fund_by_code_d, cninfo_items_d, risk_pool_d)
        short_d, mid_d = stock_diagnosis.compute_v2_short_mid(
            market, symbol, bars_260_asc, idx_map_d.get(market) or [], idx_bear_d.get(market, False),
            fund_by_code_d, alerts_d, has_sev_d, fin_diag_d,
        )
        res["short_judgment"] = {
            "rating": short_d.get("rating"),
            "level": short_d.get("rating_level"),
            "reason": short_d.get("rating_reason"),
            "risk_alerts": short_d.get("risk_alerts") or [],
        }
        res["mid_judgment"] = {
            "rating": mid_d.get("mid_rating"),
            "level": mid_d.get("mid_level"),
            "reason": mid_d.get("mid_reason"),
            "metrics": mid_d.get("mid_metrics") or {},
        }
        long_d = _wl_long_rating(market, symbol, latest_close, closes_250_d, fund_by_code_d, alerts_d, has_sev_d)
        if fin_diag_d.get("ok") and fin_diag_d.get("red_count", 0) > 0 and not has_sev_d:
            if long_d.get("long_level") == "buy":
                long_d["long_level"] = "watch"
                long_d["long_rating"] = "财报有雷 / 降级观察"
            long_d["long_reason"] = f"财报检出 {fin_diag_d['red_count']} 项红雷；" + (long_d.get("long_reason") or "")
        res["long_judgment"] = {
            "rating": long_d.get("long_rating"),
            "level": long_d.get("long_level"),
            "reason": long_d.get("long_reason"),
            "metrics": long_d.get("long_metrics") or {},
        }
        macro_regime_d = stock_diagnosis.compute_macro_regime_7d(
            ROOT, idx_map_d.get(market) or [], idx_bear_d.get(market, False), risk_pool_d
        )
        res["deep_diag"] = stock_diagnosis.compute_stock_deep_diag(
            market, symbol, bars_260_asc, idx_map_d.get(market) or [], idx_bear_d.get(market, False),
            fin_diag_d, short_d, mid_d, macro_regime_override=macro_regime_d,
        )
        # 优先读取 Gemini 多维度板块归属（meta/stock_sectors_gemini.json），避免粗糙关键词误判（如把轨交判成军工）
        sec_doc_d = _read_json(META / "sectors_latest.json", {"hot": [], "core": []})
        sec_pool_d = list(sec_doc_d.get("hot") or []) + list(sec_doc_d.get("core") or [])
        gem_sec_doc = _read_json(META / "stock_sectors_gemini.json", {})
        gem_items = gem_sec_doc.get("items") if isinstance(gem_sec_doc, dict) else {}
        sec_key = f"{str(market or 'CN').upper()}:{str(symbol or '').upper()}"
        gem_prof = (gem_items or {}).get(sec_key) if isinstance(gem_items, dict) else None
        if gem_prof:
            res["sector_profile"] = {
                **gem_prof,
                "source": f"Gemini ({gem_sec_doc.get('model') or 'gemini'})",
                "updated_at": gem_sec_doc.get("updated_at"),
            }
        sec_matches_d = []
        if gem_prof and isinstance(gem_prof.get("matched_etf_names"), list):
            want_etfs = {str(x).strip() for x in gem_prof.get("matched_etf_names") or [] if str(x).strip()}
            for _sc in sec_pool_d:
                _sn = str(_sc.get("name") or "")
                if _sn in want_etfs:
                    _p1 = _sc.get("pct_1d")
                    _p5 = _sc.get("pct_5d")
                    if _p1 is not None and float(_p1) >= 1.2:
                        _st = "主线领涨"
                    elif _p1 is not None and float(_p1) <= -2.0 and (_p5 is None or float(_p5) <= -1.5):
                        _st = "抽血退潮"
                    else:
                        _st = "常规震荡"
                    sec_matches_d.append({
                        "name": _sn, "symbol": _sc.get("symbol"),
                        "pct_1d": _p1, "pct_5d": _p5, "stage_tag": _st,
                    })
        else:
            wl_blob_d = " ".join([
                str(wl_name or ""),
                str((res.get("peer_analysis") or {}).get("business") or ""),
                str((wl_meta or {}).get("note") or "") if isinstance(locals().get("wl_meta"), dict) else "",
            ])
            if not wl_blob_d.strip():
                wl_blob_d = symbol
            for _sc in sec_pool_d:
                _sn = str(_sc.get("name") or "")
                _kws = _SECTOR_KW_MAP.get(_sn, (_sn,))
                if any(_k and _k in wl_blob_d for _k in _kws):
                    _p1 = _sc.get("pct_1d")
                    _p5 = _sc.get("pct_5d")
                    if _p1 is not None and float(_p1) >= 1.2:
                        _st = "主线领涨"
                    elif _p1 is not None and float(_p1) <= -2.0 and (_p5 is None or float(_p5) <= -1.5):
                        _st = "抽血退潮"
                    else:
                        _st = "常规震荡"
                    sec_matches_d.append({
                        "name": _sn, "symbol": _sc.get("symbol"),
                        "pct_1d": _p1, "pct_5d": _p5, "stage_tag": _st,
                    })
        res["integrated_decision"] = stock_diagnosis.compute_integrated_stock_decision(
            market, symbol, wl_name or symbol, bars_260_asc, macro_regime_d,
            res["deep_diag"], short_d, mid_d, long_d, fin_diag_d,
            peer_panel=res.get("peer_analysis"),
            sector_matches=sec_matches_d,
            ann_alerts=alerts_d,
            position=res.get("position"),
            root_dir=ROOT,
        )
    finally:
        con.close()
    return res


def _load_hithink_status() -> dict:
    doc = _read_json(META / "hithink_status.json", {})
    if doc:
        return doc
    try:
        sc = str(ROOT / "scripts")
        if sc not in sys.path:
            sys.path.insert(0, sc)
        import hithink_client as hc
        return hc.get_status()
    except Exception:
        return {"configured": False, "state": "unconfigured_standby", "label": "待填入 API Key（免费备源运行中）"}


def _load_health() -> dict:
    dual = _read_json(META / "dual_check_latest.json", {})
    wd = _read_json(META / "watchdog_status.json", {})
    lat = _read_json(META / "news_latency_latest.json", {})
    man = _read_json(META / "MANIFEST.json", {})
    ht = _load_hithink_status()
    cal = _read_json(META / "source_calibration_latest.json", {})
    spec = _read_json(META / "ashare_special_latest.json", {})
    lim_d = ((spec.get("limit_pools") or {}).get("data") or {})
    return {
        "updated_at": _now_iso(),
        "paused_all": PAUSE_ALL_FLAG.exists(),
        "dual_check": dual,
        "watchdog": wd,
        "news_latency": lat,
        "manifest": man,
        "hithink": ht,
        "source_calibration": cal,
        "ashare_special_summary": {
            "updated_at": spec.get("updated_at"),
            "trade_date": lim_d.get("trade_date"),
            "source": (spec.get("limit_pools") or {}).get("active_source"),
            "zt_count": lim_d.get("zt_count"),
            "zb_count": lim_d.get("zb_count"),
            "dt_count": lim_d.get("dt_count"),
            "seal_rate": lim_d.get("seal_rate"),
            "max_boards": lim_d.get("max_boards"),
            "lhb_stocks": ((spec.get("lhb") or {}).get("data") or {}).get("stock_count"),
            "hot_count": ((spec.get("hot_stocks") or {}).get("data") or {}).get("count"),
        },
        "feishu_push": _read_json(STRATEGIES_FILE, {}).get("feishu_push", {"enabled": False, "status": "paused_placeholder"}),
    }


def _load_market_group(specs: list[tuple]) -> list[dict]:
    out = []
    if not DB.exists():
        return out
    con = _ro_con()
    try:
        for spec in specs:
            mkt, sym, name = spec[0], spec[1], spec[2]
            grp = spec[3] if len(spec) > 3 else mkt
            rows = con.execute(
                "SELECT date, close FROM bars_daily WHERE market=? AND symbol=? ORDER BY date DESC LIMIT 20",
                (mkt, sym),
            ).fetchall()
            if not rows or rows[0][1] is None:
                continue
            c = float(rows[0][1])
            prev = float(rows[1][1]) if len(rows) > 1 and rows[1][1] else None
            pct = round((c - prev) / prev * 100, 2) if prev else None
            stale_days = None
            try:
                stale_days = (datetime.now(CST).date() - datetime.strptime(str(rows[0][0])[:10], "%Y-%m-%d").date()).days
            except Exception:
                pass
            out.append({
                "market": mkt,
                "symbol": sym,
                "name": name,
                "group": grp,
                "date": rows[0][0],
                "close": round(c, 4 if mkt == "FX" else 2),
                "pct_chg": pct,
                "stale_days": stale_days,
                "stale_warn": bool(stale_days is not None and stale_days > 4),
                "spark": [round(float(r[1]), 4 if mkt == "FX" else 2) for r in reversed(rows) if r[1] is not None],
            })
    finally:
        con.close()
    return out


def _load_futures_with_trend() -> tuple[list[dict], list[dict], str | None]:
    """Return (all_items_with_15d_spark, alert_movers_sorted_by_abs_pct, updated_at)."""
    doc = _read_json(META / "futures_latest.json", {"items": []})
    items = doc.get("items") or []
    updated_at = doc.get("updated_at")
    if DB.exists() and items:
        con = _ro_con()
        try:
            for it in items:
                mkt, sym = it.get("market"), it.get("symbol")
                # Prefer 15-trading-day daily history from bars_daily for real half-month trend!
                drows = con.execute(
                    "SELECT close FROM bars_daily WHERE market=? AND symbol=? "
                    "ORDER BY date DESC LIMIT 16",
                    (mkt, sym),
                ).fetchall()
                pts = [float(r[0]) for r in reversed(drows) if r[0] is not None]
                if len(pts) < 4:
                    qrows = con.execute(
                        "SELECT price FROM futures_quotes WHERE market=? AND symbol=? "
                        "ORDER BY quote_time DESC LIMIT 24",
                        (mkt, sym),
                    ).fetchall()
                    pts = [float(r[0]) for r in reversed(qrows) if r[0] is not None]
                if len(pts) < 2 and it.get("prev_close") and it.get("price"):
                    pts = [float(it["prev_close"]), float(it["price"])]
                it["spark"] = pts
                it["spark_days"] = len(pts)
        except Exception:
            pass
        finally:
            con.close()
    movers = sorted(items, key=lambda x: abs(float(x.get("pct_chg") or 0)), reverse=True)
    return items, movers, updated_at


def _score_hot_policy_news(limit: int = 6) -> list[dict]:
    """Transparent rule-based scoring to surface high-impact policy/macro/livelihood news."""
    if not DB.exists():
        return []
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT source, published_at, title, url FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - 2500 FROM news), 0) "
            "AND (source IN ('新华网','澎湃新闻','凤凰财经','香港文汇报','环球网','财联社') "
            "OR source LIKE '%联播%' OR title LIKE '%政策%' OR title LIKE '%宏观%' OR title LIKE '%民生%' "
            "OR title LIKE '%投行%' OR title LIKE '%央行%' OR title LIKE '%美联储%' OR title LIKE '%降息%' "
            "OR title LIKE '%降准%' OR title LIKE '%LPR%' OR title LIKE '%非农%' OR title LIKE '%关税%') "
            "ORDER BY id DESC LIMIT 400"
        ).fetchall()
    finally:
        con.close()
    kw_core = ["国常会", "政治局", "降准", "降息", "LPR", "央行", "逆回购", "证监会", "财政部", "发改委", "美联储", "非农", "关税", "A股", "芯片", "人工智能"]
    scored = []
    seen = set()
    for src, pa, title, url in rows:
        t = (title or "").strip()
        if not t or t in seen:
            continue
        # Exclude company announcement format ("公司名：...") to keep policy/macro/livelihood pure
        clean_check = re.sub(r"^\[[^\]]+\]\s*", "", t)
        if ("：" in clean_check[:14] or ":" in clean_check[:14]) and "联播" not in (src or ""):
            continue
        seen.add(t)
        score = 0
        reasons = []
        if "联播" in (src or ""):
            score += 5; reasons.append("联播")
        elif src == "新华网":
            score += 4; reasons.append("新华网")
        elif src in ("澎湃新闻", "环球网", "香港文汇报", "凤凰财经"):
            score += 2; reasons.append(src)
        elif src == "财联社":
            score += 2; reasons.append("财联社")
        if "[政策" in t or "·政策" in t:
            score += 4; reasons.append("政策")
        if "宏观数据" in t:
            score += 3; reasons.append("宏观")
        if "民生" in t:
            score += 2; reasons.append("民生")
        if "投行观点" in t:
            score += 2; reasons.append("投行")
        hit_kw = [k for k in kw_core if k in t]
        if hit_kw:
            score += min(4, len(hit_kw) * 2)
            reasons.append(hit_kw[0])
        if score <= 0:
            continue
        clean = re.sub(r"^\[[^\]]+\]\s*", "", t)
        scored.append({
            "source": src,
            "published_at": pa,
            "title": clean,
            "url": url,
            "score": score,
            "reason": "·".join(dict.fromkeys(reasons[:3])),
        })
    scored.sort(key=lambda x: (x["score"], x["published_at"] or ""), reverse=True)
    return scored[:limit]


POLICY_RATE_7D = 1.40  # 当前央行7天期逆回购政策利率锚（%）；跨年比较前请先核对最新基准


def _calc_two_market_vol_ratio() -> dict:
    """两市（上证+深成指）固定 N=5 日成交额量比（放量只说明分歧变大，不含涨跌方向）。"""
    if not DB.exists():
        return {"ok": False, "error": "数据库未就绪"}
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT date, COUNT(DISTINCT symbol) AS cnt, SUM(amount) AS total_amt "
            "FROM bars_daily "
            "WHERE market='CN_INDEX' AND symbol IN ('000001','399001') AND amount IS NOT NULL AND amount > 0 "
            "GROUP BY date HAVING cnt >= 2 "
            "ORDER BY date DESC LIMIT 12"
        ).fetchall()
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        con.close()
    if len(rows) < 6:
        return {"ok": False, "error": "两市完整成交额天数不足6日"}
    latest_d, _, latest_amt = rows[0]
    prev5 = [float(r[2]) for r in rows[1:6]]
    avg5 = sum(prev5) / 5.0 if prev5 else 0.0
    if avg5 <= 0:
        return {"ok": False, "error": "5日均量无效"}
    vr = round(float(latest_amt) / avg5, 2)
    latest_yi = round(float(latest_amt) / 1e8, 0)
    avg5_yi = round(avg5 / 1e8, 0)
    if vr >= 1.25:
        label = "明显放量（分歧加大）"
        level = "high"
    elif vr <= 0.80:
        label = "明显缩量（观望情绪浓）"
        level = "low"
    else:
        label = "量能平稳（常态换手）"
        level = "mid"
    return {
        "ok": True,
        "date": str(latest_d)[:10],
        "window_n": 5,
        "latest_amt_yi": latest_yi,
        "avg5_amt_yi": avg5_yi,
        "vol_ratio_5d": vr,
        "label": label,
        "level": level,
        "note": "放量只说明分歧变大，不含涨跌方向；配窄广度=权重换手，配高广度=全市场参与。固定 5 日窗口防口径飘移。",
    }


def _build_three_layer_board(
    erp_doc: dict,
    long_cycle_doc: dict,
    repo_doc: dict,
    macro_core: list[dict],
    fx_pairs: list[dict],
    etf_ratio: dict,
    smart_doc: dict,
    gm_display: list[dict],
    breadth: dict,
    three_raw: dict,
) -> dict:
    """组装三层资金追踪体检数据（环境层 · 结构层 · 波动层）。"""
    # ---------- 第一层：环境层（慢变量 · 资金松紧） ----------
    erp_series = erp_doc.get("series") or []
    pe_5y = [float(x["pe"]) for x in erp_series[-60:] if x.get("pe") is not None]
    pe_cur = erp_doc.get("pe_ttm")
    pe_pct_5y = None
    if pe_cur is not None and pe_5y:
        pe_pct_5y = round(sum(1 for v in pe_5y if v <= float(pe_cur)) / len(pe_5y) * 100.0, 1)
    y10_pts = [float(x["y10"]) for x in erp_series[-6:] if x.get("y10") is not None]
    y10_cur = erp_doc.get("cn10y")
    y10_dir = "走平"
    y10_delta_bps = None
    if len(y10_pts) >= 2:
        diff_y = y10_pts[-1] - y10_pts[0]
        y10_delta_bps = round(diff_y * 100.0, 1)
        if diff_y <= -0.05:
            y10_dir = "下行"
        elif diff_y >= 0.05:
            y10_dir = "上行"
    if pe_pct_5y is not None and pe_pct_5y <= 40 and y10_dir == "下行":
        pb_combo, pb_level = "宽松组合（低估值+利率下行）", "low"
    elif pe_pct_5y is not None and pe_pct_5y >= 70 and y10_dir == "上行":
        pb_combo, pb_level = "偏紧组合（高估值+利率上行）", "high"
    else:
        pb_combo, pb_level = "中性组合（环境不极端）", "mid"

    repo_latest = (repo_doc.get("latest") or {})
    fdr007 = repo_latest.get("FDR007")
    if fdr007 is not None:
        fdr_spread = round((float(fdr007) - POLICY_RATE_7D) * 100.0, 1)
        if fdr_spread <= 2.0:
            bank_state, bank_level = "资金偏松（贴近/低于政策利率）", "low"
        elif fdr_spread >= 10.0:
            bank_state, bank_level = "偏紧平衡（高于政策利率10bp+）", "high"
        else:
            bank_state, bank_level = "中性偏稳（略高于政策利率）", "mid"
    else:
        fdr_spread = None
        bank_state, bank_level = "数据待更新", "na"

    macro_map = {x.get("key"): x for x in (macro_core or []) if x.get("key")}
    sp_item = macro_map.get("CN_US_10Y_SPREAD") or {}
    ga_sp = ((long_cycle_doc.get("global_anchors") or {}).get("cn_us_spread")) or {}
    cn_us_bps = sp_item.get("value") if sp_item.get("value") is not None else ga_sp.get("spread_bps")
    cn_us_date = sp_item.get("date") or ga_sp.get("date")

    fx_raw = (three_raw.get("fx") or {}) if isinstance(three_raw, dict) else {}
    cnh_live = fx_raw.get("usdcnh") or {}
    cnh_fallback = next((x for x in (fx_pairs or []) if x.get("symbol") == "USDCNH"), {})
    if cnh_live.get("price") is not None:
        cnh_val = cnh_live["price"]
        cnh_pct = cnh_live.get("pct_chg")
        cnh_date = cnh_live.get("date")
        cnh_src = "实时"
    else:
        cnh_val = cnh_fallback.get("close")
        cnh_pct = cnh_fallback.get("pct_chg")
        cnh_date = cnh_fallback.get("date")
        cnh_src = "日线快照"

    env_block = {
        "pe_bond": {
            "title": "估值分位 & 10年国债方向",
            "pe_ttm": pe_cur,
            "pe_pct_5y": pe_pct_5y,
            "pe_window_n": len(pe_5y),
            "cn10y": y10_cur,
            "y10_dir": y10_dir,
            "y10_delta_bps": y10_delta_bps,
            "combo": pb_combo,
            "level": pb_level,
            "date": erp_doc.get("date"),
            "note": "看的是历史分位与利率方向，不是绝对高低；决定水位好坏，不告诉哪天启动。",
        },
        "bank_rate": {
            "title": "银行体系资金价格（DR007口径）",
            "fdr007": fdr007,
            "fr007": repo_latest.get("FR007"),
            "policy_rate": POLICY_RATE_7D,
            "spread_bps": fdr_spread,
            "state": bank_state,
            "level": bank_level,
            "date": repo_doc.get("date"),
            "note": "用银行间7天质押式回购定盘 FDR007 对比当期政策利率锚；跨年比较前需核对基准是否调整。",
        },
        "fx_spread": {
            "title": "中美利差 & 离岸人民币",
            "cn_us_bps": cn_us_bps,
            "cn_us_date": cn_us_date,
            "usdcnh": cnh_val,
            "usdcnh_pct": cnh_pct,
            "usdcnh_date": cnh_date,
            "usdcnh_src": cnh_src,
            "level": "high" if (cn_us_bps is not None and float(cn_us_bps) <= -280) else "mid",
            "note": "利差深度倒挂会约束降息节奏；但2025年4月后旧关系变钝，不可仅凭倒挂就看空人民币，需结合出口顺差与结汇。",
        },
        "summary_note": "环境层只描述资金偏松还是偏紧（影响估值分母），不回答什么时候买、买什么、买多少。",
    }

    # ---------- 第二层：结构层（中变量 · 2~6个月 · 6项不打分体检表） ----------
    items: list[dict] = []

    # 1. [锚] 全市场估值锚
    mv = (long_cycle_doc.get("market_valuation")) or {}
    all_pe = mv.get("all_pe") or {}
    bf = mv.get("buffett") or {}
    pe_q10 = all_pe.get("pct_10y") if all_pe.get("pct_10y") is not None else all_pe.get("pct_all")
    bf_q10 = bf.get("pct_10y") if bf.get("pct_10y") is not None else bf.get("pct_all")
    val_date = all_pe.get("date") or bf.get("date") or ""
    if pe_q10 is None and bf_q10 is None:
        v_zone, v_hint, v_basis = "缺失", "待采集", "暂无全A估值数据"
    else:
        qs = [float(x) for x in (pe_q10, bf_q10) if x is not None]
        avg_q = sum(qs) / len(qs)
        if bf_q10 is not None and float(bf_q10) >= 70 and pe_q10 is not None and float(pe_q10) <= 45:
            v_zone, v_hint = "中性", "总量不低·普通股偏便宜"
            v_basis = f"市值/GDP {bf.get('ratio_pct')}%（近10年分位 {bf_q10}%），中位PE {all_pe.get('middle_pe')}（近10年分位 {pe_q10}%），总量与个股分化"
        elif avg_q <= 35:
            v_zone, v_hint = "偏低", "整体便宜"
            v_basis = f"中位PE {all_pe.get('middle_pe') or '--'}（分位 {pe_q10 or '--'}%），市值/GDP {bf.get('ratio_pct') or '--'}%（分位 {bf_q10 or '--'}%）"
        elif avg_q >= 70:
            v_zone, v_hint = "偏高", "整体偏贵"
            v_basis = f"中位PE {all_pe.get('middle_pe') or '--'}（分位 {pe_q10 or '--'}%），市值/GDP {bf.get('ratio_pct') or '--'}%（分位 {bf_q10 or '--'}%）"
        else:
            v_zone, v_hint = "中性", "估值居中"
            v_basis = f"中位PE {all_pe.get('middle_pe') or '--'}（分位 {pe_q10 or '--'}%），市值/GDP {bf.get('ratio_pct') or '--'}%（分位 {bf_q10 or '--'}%）"
    items.append({
        "group": "锚",
        "name": "全市场估值锚（市值/GDP + 中位PE）",
        "zone": v_zone,
        "zone_hint": v_hint,
        "basis": v_basis,
        "date": str(val_date)[:10] if val_date else "",
        "caveat": "已注明近10年分位窗口，防权重股掩盖大多数普通股估值。",
    })

    # 2. [锚] 股债利差轨道（±1标准差）
    erp_val = erp_doc.get("erp_pct")
    erp_hi = erp_doc.get("plus1std")
    erp_lo = erp_doc.get("minus1std")
    erp_date = str(erp_doc.get("date") or "")[:10]
    if erp_val is None or erp_hi is None or erp_lo is None:
        e_zone, e_hint, e_basis = "缺失", "待采集", "暂无股债利差轨道数据"
    else:
        ev, eh, el = float(erp_val), float(erp_hi), float(erp_lo)
        if ev >= eh:
            e_zone, e_hint = "偏低", "上轨外·相对债券便宜"
            e_basis = f"ERP {ev:.2f}% ≥ 上轨 {eh:.2f}%（均值 {erp_doc.get('mean_erp')}%），处于高性价比极端区"
        elif ev <= el:
            e_zone, e_hint = "偏高", "下轨外·相对债券偏贵"
            e_basis = f"ERP {ev:.2f}% ≤ 下轨 {el:.2f}%（均值 {erp_doc.get('mean_erp')}%），债券性价比更高"
        else:
            e_zone, e_hint = "中性", "轨道内噪音区"
            e_basis = f"ERP {ev:.2f}% 位于 [{el:.2f}%, {eh:.2f}%] 之间（近120点分位 {erp_doc.get('pct_rank')}%），未破极端轨道"
    items.append({
        "group": "锚",
        "name": "股债利差轨道（±1 标准差上下轨）",
        "zone": e_zone,
        "zone_hint": e_hint,
        "basis": e_basis,
        "date": erp_date,
        "caveat": "上/下轨是区域不是反转信号，中间段纯属噪音不单独下结论。",
    })

    # 3. [锚] 稳定资金季报持仓（汇金/证金/国家队）
    sh_res = smart_doc.get("results") or []
    sh_dates = sorted({str(r.get("report_date") or "")[:10] for r in sh_res if r.get("report_date")})
    sh_date = sh_dates[-1] if sh_dates else ""
    sh_cnt = int(smart_doc.get("scanned_count") or len(sh_res) or 0)
    sh_demo = bool(smart_doc.get("using_demo_list", False))
    if not sh_res:
        s_zone, s_hint, s_basis = "缺失", "待采集", "暂无稳定资金季报样本"
    else:
        hit_total = sum(len(r.get("hits") or []) for r in sh_res)
        if sh_demo or sh_cnt < 10:
            s_zone, s_hint = "中性", f"小样本参考（仅{sh_cnt}只）"
            s_basis = f"报告期 {sh_date or '--'}，扫描 {sh_cnt} 只代表股命中 {hit_total} 条长钱底仓（非全市场汇总）"
        else:
            s_zone, s_hint = "中性", "底仓稳定"
            s_basis = f"报告期 {sh_date or '--'}，扫描 {sh_cnt} 只命中 {hit_total} 条"
    items.append({
        "group": "锚",
        "name": "稳定资金季报持仓（汇金/证金等）",
        "zone": s_zone,
        "zone_hint": s_hint,
        "basis": s_basis,
        "date": sh_date,
        "caveat": "季报滞后1–2个月；市值涨≠增持，挤出前十≠清仓，需连续多季看。",
    })

    # 4. [验证] 沪深300股指期货 IF 年化基差率
    if_doc = (three_raw.get("if_basis") or {}) if isinstance(three_raw, dict) else {}
    if_main = if_doc.get("main") or {}
    if if_doc.get("ok") and if_main.get("ann_basis_pct") is not None:
        ann = float(if_main["ann_basis_pct"])
        if_zone = "偏低" if ann <= -6.0 else ("偏高" if ann >= 1.0 else "中性")
        if_hint = "深贴水·对冲需求强" if if_zone == "偏低" else ("升水·定价偏积极" if if_zone == "偏高" else "温和贴水·常规")
        if_basis = f"主力 {if_main.get('code')} 剩{if_main.get('dte')}天，贴/升水 {if_main.get('basis'):+.1f}点，年化 {ann:+.2f}%"
        if_date = str(if_doc.get("date") or "")[:10]
    else:
        if_zone, if_hint = "缺失", "待采集"
        if_basis = "尚未生成 meta/three_layer_latest.json，请运行 ingest_three_layer.py"
        if_date = ""
    items.append({
        "group": "验证",
        "name": "IF 股指期货年化基差率",
        "zone": if_zone,
        "zone_hint": if_hint,
        "basis": if_basis,
        "date": if_date,
        "caveat": "已按剩余天数折算年化，剔除远近月期限错觉；需结合分红与资金成本。",
    })

    # 5. [验证] 宽基 ETF 份额变化速率（去成交量干扰）
    sh_20d = etf_ratio.get("shares_20d")
    sh_tot = etf_ratio.get("shares_total_yi")
    er_date = str(etf_ratio.get("date") or "")[:10]
    if etf_ratio.get("exists") and sh_20d is not None and sh_tot and float(sh_tot) > 0:
        rate_20d = round(float(sh_20d) / float(sh_tot) * 100.0, 2)
        if rate_20d >= 5.0:
            etf_zone, etf_hint = "偏高", "份额加速流入"
        elif rate_20d <= -3.0:
            etf_zone, etf_hint = "偏低", "被动资金撤离"
        else:
            etf_zone, etf_hint = "中性", "份额变化平稳"
        etf_basis = f"CR4 300ETF近20日份额 {float(sh_20d):+.1f}亿份（增速 {rate_20d:+.2f}%），总规模 {etf_ratio.get('aum_yi')}亿"
    else:
        etf_zone, etf_hint, etf_basis = "缺失", "待采集", "暂无宽基ETF份额速率数据"
    items.append({
        "group": "验证",
        "name": "宽基 ETF 份额变化速率",
        "zone": etf_zone,
        "zone_hint": etf_hint,
        "basis": etf_basis,
        "date": er_date,
        "caveat": "只看份额变化速率不看成交量；当前口径为4只核心300ETF（非全部19只）。",
    })

    # 6. [验证] 恒生指数先行验证（外部风险偏好）
    hsi = next((x for x in (gm_display or []) if x.get("symbol") == "HSI"), {})
    hsi_close = hsi.get("close")
    hsi_spark = [float(v) for v in (hsi.get("spark") or []) if v is not None]
    hsi_date = str(hsi.get("date") or "")[:10]
    if hsi_close is not None and len(hsi_spark) >= 5:
        ma20 = sum(hsi_spark) / len(hsi_spark)
        dev = (float(hsi_close) - ma20) / ma20 * 100.0 if ma20 > 0 else 0.0
        if dev >= 2.5:
            h_zone, h_hint = "偏高", "企稳转强·外部改善"
        elif dev <= -2.5:
            h_zone, h_hint = "偏低", "破位偏弱·风险收缩"
        else:
            h_zone, h_hint = "中性", "区间震荡"
        h_basis = f"现价 {hsi_close}，相对近{len(hsi_spark)}日均线 {ma20:.0f} 偏离 {dev:+.2f}%（当日 {hsi.get('pct_chg') or 0:+.2f}%）"
    else:
        h_zone, h_hint, h_basis = "缺失", "待采集", "暂无恒生指数走势数据"
    items.append({
        "group": "验证",
        "name": "恒生指数先行验证（港股）",
        "zone": h_zone,
        "zone_hint": h_hint,
        "basis": h_basis,
        "date": hsi_date,
        "caveat": "只作外部风险偏好与美元流动性验证器，历史上领先关系并不固定。",
    })

    # 覆盖率、日期跨度与四句话记录
    valid_items = [it for it in items if it["zone"] != "缺失"]
    valid_cnt = len(valid_items)
    low_cnt = sum(1 for it in valid_items if it["zone"] == "偏低")
    mid_cnt = sum(1 for it in valid_items if it["zone"] == "中性")
    high_cnt = sum(1 for it in valid_items if it["zone"] == "偏高")
    coverage_ok = valid_cnt >= 4

    dates_ok = []
    for it in valid_items:
        ds = it.get("date") or ""
        if len(ds) >= 10:
            try:
                dates_ok.append(datetime.strptime(ds[:10], "%Y-%m-%d").date())
            except Exception:
                pass
    if dates_ok:
        d_min, d_max = min(dates_ok), max(dates_ok)
        span_days = (d_max - d_min).days
        d_min_s, d_max_s = d_min.isoformat(), d_max.isoformat()
    else:
        span_days, d_min_s, d_max_s = 0, "", ""
    skew_warn = span_days >= 30

    if not coverage_ok:
        status_tag = f"覆盖不足（{valid_cnt}/6，仅观察）"
        status_level = "mid"
    elif low_cnt >= 4:
        status_tag = "多项一致（偏低）"
        status_level = "low"
    elif high_cnt >= 4:
        status_tag = "多项一致（偏高）"
        status_level = "high"
    elif mid_cnt >= 4:
        status_tag = "多项中性（区间震荡）"
        status_level = "mid"
    else:
        status_tag = "结构分歧（未达4项同向）"
        status_level = "mid"

    basis_txt = f"有效覆盖 {valid_cnt}/6 项：{low_cnt} 项偏低、{mid_cnt} 项中性、{high_cnt} 项偏高"
    if span_days > 0:
        basis_txt += f"；数据日期跨度 {span_days} 天（{d_min_s} 至 {d_max_s}）"
        if skew_warn:
            basis_txt += "，截面不齐，仅作结构观察。"
    record_4 = {
        "state": f"{status_tag}" + (" · 不打总分，防虚假精确" if coverage_ok else ""),
        "horizon": "2–3 个月（最多不超过半年；不代表更长周期立场）",
        "basis": basis_txt,
        "invalidation": "当缺失项补齐、季报更新后出现 ≥ 4 项同向（且日期跨度收窄至 30 天内），本条记录需重做。",
    }

    structure_block = {
        "items": items,
        "valid_count": valid_cnt,
        "total_count": 6,
        "coverage_ok": coverage_ok,
        "low_count": low_cnt,
        "mid_count": mid_cnt,
        "high_count": high_cnt,
        "date_min": d_min_s,
        "date_max": d_max_s,
        "date_span_days": span_days,
        "date_skew_warn": skew_warn,
        "status_tag": status_tag,
        "status_level": status_level,
        "record_4": record_4,
    }

    # ---------- 第三层：波动层（快变量 · 几天~2周 · 3组独立检验） ----------
    vol_ratio_doc = _calc_two_market_vol_ratio()
    pcr_doc = (three_raw.get("option_pcr") or {}) if isinstance(three_raw, dict) else {}

    up_p = breadth.get("up_pct")
    up_amt_p = breadth.get("up_amt_pct")
    abd = breadth.get("amt_breadth_diff")
    if abd is None and up_amt_p is not None and up_p is not None:
        abd = round(float(up_amt_p) - float(up_p), 1)
    trin_v = breadth.get("trin_amt")
    trin_st = breadth.get("trin_status") or ("不适用（分母为0）" if trin_v is None else "结构正常")

    if abd is not None and float(abd) >= 12.0 and up_p is not None and float(up_p) < 50.0:
        g1_verdict, g1_lvl = "警惕权重假红", "high"
    elif up_p is not None and float(up_p) >= 80.0:
        g1_verdict, g1_lvl = "普涨高潮·防次日分歧", "high"
    elif up_p is not None and float(up_p) <= 20.0:
        g1_verdict, g1_lvl = "普跌冰点·观察反抽", "low"
    else:
        g1_verdict, g1_lvl = "结构分化·常态", "mid"

    volatility_block = {
        "mid_phase": status_tag,
        "mid_phase_note": "相位比数值更重要：同一短期指标在趋势中段与末端含义可能相反，须先看上方结构层。",
        "window_note": "短期波动指标有效期仅几天到两周，超过窗口会均值回归，切忌拿来判断 2–3 个月行情。",
        "group_structure": {
            "title": "组1 · 涨跌结构（同源 · 仅计1票）",
            "verdict": g1_verdict,
            "level": g1_lvl,
            "date": breadth.get("date"),
            "up_pct": up_p,
            "up_amt_pct": up_amt_p,
            "amt_breadth_diff": abd,
            "amt_breadth_label": breadth.get("amt_breadth_label") or "",
            "trin_amt": trin_v,
            "trin_status": trin_st,
            "note": "广度、额价差、阿姆氏来自同一组涨跌数据，三项同向是一个证据说三遍，只能计 1 票。",
        },
        "group_participation": {
            "title": "组2 · 参与度（固定5日窗口 · 独立1票）",
            **vol_ratio_doc,
        },
        "group_options": {
            "title": "组3 · 衍生品防守（300ETF期权PCR · 独立1票）",
            **(pcr_doc if pcr_doc.get("ok") else {
                "ok": False,
                "sentiment": "待采集",
                "level": "na",
                "note": "尚未生成 meta/three_layer_latest.json，运行 ingest_three_layer.py 后启用（仅510300，不混500）。",
            }),
        },
    }

    return {
        "ok": True,
        "updated_at": _now_iso(),
        "raw_updated_at": three_raw.get("updated_at") if isinstance(three_raw, dict) else None,
        "env": env_block,
        "structure": structure_block,
        "volatility": volatility_block,
    }


_SECTOR_KW_MAP: dict[str, tuple[str, ...]] = {
    "半导体": ("半导体", "芯片", "晶圆", "靶材", "光刻", "硅", "电子化学", "有研", "锦华", "英伟达", "GPU"),
    "芯片": ("芯片", "半导体", "GPU", "算力", "光刻", "靶材", "有研", "英伟达"),
    "通信算力": ("算力", "通信", "光模块", "CPO", "数据中心", "GPU", "英伟达", "阿里"),
    "人工智能": ("AI", "人工智能", "大模型", "算力", "英伟达", "阿里", "快手", "美团", "小米"),
    "云计算": ("云", "数据中心", "阿里", "快手", "美团", "算力"),
    "光伏": ("光伏", "硅料", "组件", "新能源"),
    "电池": ("电池", "锂电", "储能", "新能源", "小米"),
    "新能源": ("新能源", "光伏", "电池", "储能", "电车", "小米"),
    "银行": ("银行", "高股息", "红利", "金融"),
    "红利": ("红利", "高股息", "水电", "电力", "银行", "长江电力"),
    "证券": ("证券", "券商", "金融"),
    "白酒": ("白酒", "消费", "食品"),
    "医药": ("医药", "生物", "医疗", "药"),
    "有色": ("有色", "稀土", "铜", "铝", "金属", "靶材", "新材", "有研", "锦华"),
    "军工": ("军工", "航空", "航天", "国防", "导弹", "舰船"),
    "房地产": ("地产", "房地产", "建材", "物业"),
}


def _enrich_sectors_overview(
    sec_hot: list[dict],
    sec_core: list[dict],
    indices: list[dict],
    watchlist: list[dict],
    wl_news_match: dict,
) -> dict:
    """丰富板块数据：相对沪深300超额、阶段标签、关联自选股与风格总结。"""
    hs300 = next((x for x in (indices or []) if x.get("symbol") == "000300"), {})
    b1 = hs300.get("pct_chg")
    b5 = hs300.get("pct_5d")

    wl_corpus = []
    for w in (watchlist or []):
        key = f"{str(w.get('market') or 'CN').upper()}:{str(w.get('symbol') or '').upper()}"
        wm = (wl_news_match or {}).get(key) or {}
        dims = wm.get("dims") or {}
        txt = " ".join([
            str(w.get("name") or ""),
            str(w.get("note") or ""),
            str(wm.get("business") or ""),
            str(dims.get("sector") or ""),
        ])
        wl_corpus.append((w, txt))

    raw_all = list(sec_hot or []) + list(sec_core or [])
    items: list[dict] = []
    for s in raw_all:
        name = str(s.get("name") or "")
        p1 = s.get("pct_1d")
        p5 = s.get("pct_5d")
        p15 = s.get("pct_15d")
        alpha_1d = round(float(p1) - float(b1), 2) if (p1 is not None and b1 is not None) else None
        alpha_5d = round(float(p5) - float(b5), 2) if (p5 is not None and b5 is not None) else None

        if (p1 is not None and float(p1) >= 1.2) or (alpha_5d is not None and alpha_5d >= 2.0):
            stage_tag, stage_level = "主线领涨", "buy"
        elif name in ("银行", "红利", "白酒") and p1 is not None and float(p1) >= 0.5:
            stage_tag, stage_level = "防守护盘", "hold"
        elif (p1 is not None and float(p1) <= -2.5) and (p5 is None or float(p5) <= -1.5):
            stage_tag, stage_level = "抽血退潮", "sell"
        else:
            stage_tag, stage_level = "常规震荡", "watch"

        kws = _SECTOR_KW_MAP.get(name, (name,))
        matched_wl = []
        for w, txt in wl_corpus:
            if any(k and k in txt for k in kws):
                matched_wl.append({
                    "market": w.get("market"),
                    "symbol": w.get("symbol"),
                    "name": w.get("name"),
                })

        items.append({
            **s,
            "alpha_1d": alpha_1d,
            "alpha_5d": alpha_5d,
            "stage_tag": stage_tag,
            "stage_level": stage_level,
            "matched_wl": matched_wl[:4],
        })

    by_p1 = sorted([x for x in items if x.get("pct_1d") is not None], key=lambda x: float(x["pct_1d"]), reverse=True)
    leaders = [{"name": x["name"], "symbol": x.get("symbol"), "pct_1d": x["pct_1d"]} for x in by_p1[:3]]
    laggards = [{"name": x["name"], "symbol": x.get("symbol"), "pct_1d": x["pct_1d"]} for x in list(reversed(by_p1[-3:]))]

    hot_vals = [float(x["pct_1d"]) for x in items if x.get("group") == "hot" and x.get("pct_1d") is not None]
    core_vals = [float(x["pct_1d"]) for x in items if x.get("group") == "core" and x.get("pct_1d") is not None]
    hot_avg = round(sum(hot_vals) / len(hot_vals), 2) if hot_vals else None
    core_avg = round(sum(core_vals) / len(core_vals), 2) if core_vals else None
    if hot_avg is not None and core_avg is not None:
        diff = hot_avg - core_avg
        if diff <= -1.2:
            style_verdict = f"防守权重护盘（常规均值 {core_avg:+.2f}%），高弹性科技题材回撤（热门均值 {hot_avg:+.2f}%）"
        elif diff >= 1.2:
            style_verdict = f"科技与弹性题材领涨主线（热门均值 {hot_avg:+.2f}% vs 常规 {core_avg:+.2f}%），风格偏进攻"
        else:
            style_verdict = f"板块轮动均衡（热门 {hot_avg:+.2f}% vs 常规 {core_avg:+.2f}%），重点盯主线前排与关联自选"
    else:
        style_verdict = "板块数据同步中，关注领涨与退潮分化"

    dates = sorted({str(x.get("date") or "")[:10] for x in items if x.get("date")})
    return {
        "ok": True,
        "items": items,
        "summary": {
            "date": dates[-1] if dates else "",
            "total": len(items),
            "up_count": sum(1 for x in items if x.get("pct_1d") is not None and float(x["pct_1d"]) > 0),
            "dn_count": sum(1 for x in items if x.get("pct_1d") is not None and float(x["pct_1d"]) < 0),
            "hot_avg_1d": hot_avg,
            "core_avg_1d": core_avg,
            "hs300_1d": b1,
            "leaders": leaders,
            "laggards": laggards,
            "style_verdict": style_verdict,
        },
    }


def _build_dingpan_board(
    indices: list[dict],
    breadth: dict,
    pb_doc: dict,
    dingpan_cfg: dict,
    watchlist: list[dict],
) -> dict:
    """组装盯盘作战台实时风控灯与全自选剧本价位位置。"""
    now = datetime.now(CST)
    hm = now.hour * 60 + now.minute
    is_weekday = now.weekday() < 5
    if is_weekday and (9 * 60 + 30) <= hm < (10 * 60 + 30):
        session_label = "早盘高波动（9:30–10:30）：慎追高慎杀跌"
        session_level = "warn"
    elif is_weekday and (10 * 60 + 30) <= hm <= (14 * 60 + 20):
        session_label = "盘中比对窗口（10:30–14:20）：核对量价三层共振"
        session_level = "active"
    elif is_weekday and (14 * 60 + 20) < hm <= (14 * 60 + 55):
        session_label = "尾盘确认窗口（14:30–14:50）：核对收盘防守线"
        session_level = "focus"
    else:
        session_label = "休市时段：适合生成与复核盘前作战剧本"
        session_level = "idle"

    crash_thr = float((dingpan_cfg or {}).get("crash_drop_pct", -2.0))
    div_ratio = float((dingpan_cfg or {}).get("index_divergence_down_ratio", 0.72))
    mp = (pb_doc or {}).get("market_playbook") or {}
    mp_idxs = mp.get("indices") or {}
    idx_map = {str(x.get("symbol")): x for x in (indices or [])}

    index_status = []
    crash_hits = []
    for sym, fallback_name in (("000001", "上证指数"), ("399006", "创业板指"), ("000688", "科创50")):
        cur = idx_map.get(sym) or {}
        ref = mp_idxs.get(sym) or {}
        pct = cur.get("pct_chg") if cur.get("pct_chg") is not None else ref.get("pct_1d")
        close = cur.get("close") if cur.get("close") is not None else ref.get("last_close")
        sup = ref.get("support")
        res = ref.get("resistance")
        broken = bool(close is not None and sup is not None and float(close) < float(sup))
        sharp = bool(pct is not None and float(pct) <= crash_thr)
        if broken or sharp:
            crash_hits.append(ref.get("name") or cur.get("name") or fallback_name)
        index_status.append({
            "symbol": sym,
            "name": cur.get("name") or ref.get("name") or fallback_name,
            "close": close,
            "pct_chg": pct,
            "support": sup,
            "resistance": res,
            "avg_amount_5d_yi": ref.get("avg_amount_5d_yi"),
            "broken_support": broken,
            "sharp_drop": sharp,
        })

    sh_pct = (idx_map.get("000001") or {}).get("pct_chg")
    dn_pct = breadth.get("dn_pct")
    abd = breadth.get("amt_breadth_diff")
    fake_red = bool(
        sh_pct is not None and float(sh_pct) >= 0.1
        and ((dn_pct is not None and float(dn_pct) >= div_ratio * 100.0) or (abd is not None and float(abd) >= 12.0))
    )

    wl_map = {f"{str(w.get('market') or 'CN').upper()}:{str(w.get('symbol') or '').upper()}": w for w in (watchlist or [])}
    pb_stocks = (pb_doc or {}).get("stocks") or []
    all_playbooks = []
    for s in pb_stocks:
        key = f"{str(s.get('market') or 'CN').upper()}:{str(s.get('symbol') or '').upper()}"
        w = wl_map.get(key) or {}
        lv = s.get("levels") or {}
        close = w.get("close") if w.get("close") is not None else lv.get("last_close")
        ma20 = lv.get("core_defense_ma20")
        res = lv.get("resistance")
        b_lo, b_hi = lv.get("buy_zone_low"), lv.get("buy_zone_high")
        dist_def = round((float(close) - float(ma20)) / float(ma20) * 100.0, 2) if (close is not None and ma20 and float(ma20) > 0) else None
        dist_res = round((float(res) - float(close)) / float(close) * 100.0, 2) if (close is not None and res and float(close) > 0) else None

        pos_zone, pos_level = "区间运行", "watch"
        if close is not None:
            c = float(close)
            if ma20 is not None and c < float(ma20):
                pos_zone, pos_level = "已破防守", "danger"
            elif b_lo is not None and b_hi is not None and float(b_lo) <= c <= float(b_hi):
                pos_zone, pos_level = "回踩低吸区", "buy"
            elif dist_def is not None and 0 <= dist_def <= 2.5:
                pos_zone, pos_level = "逼近防守", "warn"
            elif res is not None and c >= float(res):
                pos_zone, pos_level = "突破压力", "buy"
            elif dist_res is not None and 0 < dist_res <= 2.5:
                pos_zone, pos_level = "逼近压力", "hold"

        live_pct = w.get("pct_chg")
        live_hi = w.get("high")
        live_lo = w.get("low")
        live_op = w.get("open")
        live_amt = w.get("amount_yi")
        live_turn = w.get("turnover_pct")
        live_time = w.get("time") or ""
        diag = s.get("diagnosis") or {}
        sc_code = str(diag.get("stratum_code") or "")
        st_line = lv.get("supertrend_line") if lv.get("supertrend_line") is not None else diag.get("supertrend_line")
        vr_cfg = s.get("volume_rules") or {}
        avg5_yi = vr_cfg.get("avg_amount_5d_yi")
        mk_s = str(s.get("market") or "CN").upper()
        est_vr = None
        if mk_s == "CN" and live_amt is not None and avg5_yi and float(avg5_yi) > 0:
            elapsed_m = _trading_elapsed_minutes()
            est_full = float(live_amt) * (240.0 / max(10, elapsed_m))
            est_vr = round(est_full / float(avg5_yi), 2)

        # Real-time 5s anomaly alert fusing diagnosis stratum + price/volume traps
        live_alert = None
        is_early_session = is_weekday and (9 * 60 + 30) <= hm < (10 * 60 + 30)
        macro_regime = str(diag.get("macro_regime") or "")
        ma5_p = lv.get("short_warn_ma5")
        ma10_p = lv.get("mid_warn_ma10")
        prev_close_p = lv.get("last_close")
        hi_ret_pct = (
            round((float(live_hi) / float(prev_close_p) - 1.0) * 100.0, 2)
            if (live_hi is not None and prev_close_p and float(prev_close_p) > 0)
            else None
        )
        pullback_from_hi = (
            round((float(close) / float(live_hi) - 1.0) * 100.0, 2)
            if (close is not None and live_hi and float(live_hi) > 0)
            else None
        )
        touched_ma_cap = bool(
            live_hi is not None and close is not None and (
                (ma5_p and float(live_hi) >= float(ma5_p) and float(close) < float(ma5_p) * 0.992)
                or (ma10_p and float(live_hi) >= float(ma10_p) and float(close) < float(ma10_p) * 0.992)
                or (ma20 and float(live_hi) >= float(ma20) and float(close) < float(ma20) * 0.992)
            )
        )
        if sc_code in ("S0", "S1") and live_pct is not None and float(live_pct) >= 0.5:
            live_alert = {"level": "danger", "text": "红雷禁追·反抽减仓窗"}
        elif crash_hits and mk_s == "CN":
            live_alert = {"level": "danger", "text": "大盘急跌避险·停低吸"}
        elif is_early_session and live_pct is not None and float(live_pct) >= 2.5:
            txt = "弱市早盘急拉禁追·防试盘诱多" if macro_regime == "弱市" else "早盘急拉慎追(防钓鱼·等10:30)"
            live_alert = {"level": "warn", "text": txt}
        elif macro_regime == "弱市" and sc_code in ("S5", "S6", "S8", "S9") and live_pct is not None and float(live_pct) >= 2.5:
            live_alert = {"level": "warn", "text": "弱市冲高禁追·等尾盘确认"}
        elif close is not None and res is not None and float(close) >= float(res) and est_vr is not None and est_vr >= 1.8:
            live_alert = {"level": "warn", "text": f"天量破高禁追({est_vr}x)"}
        elif live_hi is not None and res is not None and float(live_hi) >= float(res) and close is not None and float(close) < float(res) * 0.992:
            live_alert = {"level": "warn", "text": "疑似诱多假突破回落"}
        elif pullback_from_hi is not None and pullback_from_hi <= -1.8 and ((hi_ret_pct is not None and hi_ret_pct >= 2.2) or touched_ma_cap):
            live_alert = {"level": "warn", "text": f"冲高回落({pullback_from_hi:.1f}%)·疑似试盘诱多"}
        elif live_lo is not None and ma20 is not None and float(live_lo) < float(ma20) and close is not None and float(close) >= float(ma20) and not crash_hits:
            live_alert = {"level": "buy", "text": "疑似诱空砸破已拉回"}
        elif close is not None and ma20 is not None and float(close) < float(ma20):
            live_alert = {"level": "danger", "text": "破20日线·盯14:40尾盘"}
        elif b_lo is not None and b_hi is not None and close is not None and float(b_lo) <= float(close) <= float(b_hi):
            live_alert = {"level": "buy", "text": "进入低吸观察带"}
        elif st_line is not None and close is not None and float(close) < float(st_line):
            live_alert = {"level": "warn", "text": "跌破趋势底线防守"}

        all_playbooks.append({
            **s,
            "dingpan": bool(w.get("dingpan", s.get("dingpan", False))),
            "live_close": close,
            "live_pct_chg": live_pct,
            "live_open": live_op,
            "live_high": live_hi,
            "live_low": live_lo,
            "live_amount_yi": live_amt,
            "live_turnover_pct": live_turn,
            "live_time": live_time,
            "intraday_vol_ratio": est_vr,
            "dist_defense_pct": dist_def,
            "dist_res_pct": dist_res,
            "pos_zone": pos_zone,
            "pos_level": pos_level,
            "live_alert": live_alert,
            "diagnosis": diag,
        })

    dp_cnt = sum(1 for w in (watchlist or []) if w.get("dingpan"))
    return {
        "ok": True,
        "updated_at": _now_iso(),
        "session_label": session_label,
        "session_level": session_level,
        "crash_alert": bool(crash_hits),
        "crash_hits": crash_hits,
        "crash_drop_pct": crash_thr,
        "fake_red_alert": fake_red,
        "div_ratio_pct": round(div_ratio * 100.0, 0),
        "sh_pct": sh_pct,
        "dn_pct": dn_pct,
        "amt_breadth_diff": abd,
        "index_status": index_status,
        "all_playbooks": all_playbooks,
        "dingpan_count": dp_cnt,
    }


def _tx_symbol_prefix(market: str, symbol: str) -> str:
    mkt = str(market or "CN").upper()
    sym = str(symbol or "").strip()
    if mkt == "CN":
        if sym.startswith(("6", "900")):
            return f"sh{sym}"
        if sym.startswith(("8", "4", "92")):
            return f"bj{sym}"
        return f"sz{sym}"
    if mkt == "HK":
        return f"hk{sym.zfill(5)}"
    if mkt == "US":
        return f"us{sym.upper()}"
    return sym


_DINGPAN_INTRADAY_CACHE: dict[str, tuple[float, dict]] = {}


def _load_dingpan_intraday(market: str, symbol: str, force: bool = False) -> dict:
    """拉取盯盘股盘中逐分钟分时、内外盘五档、同行实时对照及近60日K线/均线/筹码均价。"""
    market, symbol = _normalize_symbol(symbol, market)
    ck = f"{market}:{symbol}"
    now_ts = time.time()
    cached = _DINGPAN_INTRADAY_CACHE.get(ck)
    if (not force) and cached and (now_ts - cached[0]) < 5.0:
        return {**cached[1], "from_cache": True}

    res: dict = {
        "ok": True,
        "market": market,
        "symbol": symbol,
        "updated_at": _now_iso(),
        "minutes": [],
        "minute_date": "",
        "quote": {},
        "peers": [],
        "peer_note": "",
        "bars": [],
        "est_avg_cost": None,
        "early12_vol_pct": None,
        "intraday_summary": [],
        "from_cache": False,
    }

    tx_code = _tx_symbol_prefix(market, symbol)
    # 1. 拉取近 90 日 K 线计算 60 日展示 + MA5/10/20/60 + 成交额加权均价
    if DB.exists():
        con = _ro_con()
        try:
            rows = con.execute(
                "SELECT date, open, high, low, close, volume, amount "
                "FROM bars_daily WHERE market=? AND symbol=? ORDER BY date DESC LIMIT 120",
                (market, symbol),
            ).fetchall()
            raw_bars = [
                {
                    "date": r[0],
                    "open": float(r[1]) if r[1] is not None else None,
                    "high": float(r[2]) if r[2] is not None else None,
                    "low": float(r[3]) if r[3] is not None else None,
                    "close": float(r[4]) if r[4] is not None else None,
                    "volume": float(r[5]) if r[5] is not None else 0.0,
                    "amount": float(r[6]) if r[6] is not None else 0.0,
                }
                for r in reversed(rows)
                if r[4] is not None
            ]
            closes = [b["close"] for b in raw_bars]
            def _ma(idx: int, win: int):
                if idx + 1 < win:
                    return None
                return round(sum(closes[idx - win + 1 : idx + 1]) / win, 3)

            enriched = []
            for idx, b in enumerate(raw_bars):
                enriched.append({
                    **b,
                    "ma5": _ma(idx, 5),
                    "ma10": _ma(idx, 10),
                    "ma20": _ma(idx, 20),
                    "ma60": _ma(idx, 60),
                })
            res["bars"] = enriched[-60:]
            # 简单近120日成交量加权平均成本（筹码参考线）
            v_sum = 0.0
            vp_sum = 0.0
            for b in raw_bars:
                vol = max(0.0, float(b["volume"] or 0.0))
                if vol > 0 and b["close"]:
                    avg_p = (b["open"] + b["high"] + b["low"] + b["close"]) / 4.0 if (b["open"] and b["high"] and b["low"]) else b["close"]
                    v_sum += vol
                    vp_sum += vol * avg_p
            if v_sum > 0:
                res["est_avg_cost"] = round(vp_sum / v_sum, 2)
        except Exception:
            pass
        finally:
            con.close()

    # 2. A股拉取腾讯逐分钟分时数据
    if market == "CN":
        try:
            m_url = f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={tx_code}"
            req = urllib.request.Request(m_url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=3.5) as resp:
                mj = json.loads(resp.read().decode("utf-8", errors="ignore"))
            dnode = ((mj.get("data") or {}).get(tx_code) or {}).get("data") or {}
            mlist = dnode.get("data") or []
            res["minute_date"] = str(dnode.get("date") or "")
            mins = []
            prev_cum = 0
            cum_val = 0.0
            early12_v = 0
            for idx, item in enumerate(mlist):
                ps = str(item).split()
                if len(ps) < 3:
                    continue
                t_str = ps[0]
                px = float(ps[1])
                cum_v = int(float(ps[2]))
                dv = max(0, cum_v - prev_cum)
                prev_cum = cum_v
                cum_val += dv * px
                avg_px = round(cum_val / cum_v, 3) if cum_v > 0 else px
                if idx < 12:
                    early12_v += dv
                mins.append({"t": t_str, "p": px, "v": dv, "cv": cum_v, "avg": avg_px})
            res["minutes"] = mins
            if prev_cum > 0 and len(mins) >= 25:
                res["early12_vol_pct"] = round(early12_v / prev_cum * 100.0, 1)
        except Exception:
            pass

    # 3. 批量拉取本股 + 同行龙头实时快照（内外盘、五档、分时均价、股息率）
    peer_defs = []
    try:
        ov_graph = _read_json(META / "watchlist_graph.json", {})
        g_item = ov_graph.get(ck) or {}
        comp = ((g_item.get("dims") or {}).get("competition") or {})
        for p in (comp.get("peer_list") or [])[:4]:
            psym = str(p.get("symbol") or "").strip()
            pname = str(p.get("name") or psym)
            if psym and psym != symbol and psym.isdigit() and len(psym) == 6:
                peer_defs.append({"symbol": psym, "name": pname, "tx": _tx_symbol_prefix("CN", psym)})
    except Exception:
        pass

    q_codes = [tx_code] + [p["tx"] for p in peer_defs]
    try:
        q_url = "https://qt.gtimg.cn/q=" + ",".join(q_codes)
        req = urllib.request.Request(q_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=3.5) as resp:
            raw_txt = resp.read().decode("gbk", errors="ignore")
        parsed_q = {}
        for ln in raw_txt.splitlines():
            if '="' not in ln:
                continue
            kpart, vpart = ln.split('="', 1)
            code_k = kpart.replace("v_", "").strip()
            fs = vpart.rstrip('";').split("~")
            if len(fs) > 45:
                parsed_q[code_k] = fs

        self_fs = parsed_q.get(tx_code)
        if self_fs:
            def _flt(idx: int):
                try:
                    return float(self_fs[idx]) if idx < len(self_fs) and self_fs[idx] != "" else None
                except Exception:
                    return None
            out_v = int(_flt(7) or 0)
            in_v = int(_flt(8) or 0)
            tot_oi = out_v + in_v
            res["quote"] = {
                "price": _flt(3),
                "prev_close": _flt(4),
                "open": _flt(5),
                "high": _flt(33),
                "low": _flt(34),
                "pct_chg": _flt(32),
                "amount_wan": _flt(37),
                "turnover_pct": _flt(38),
                "vol_ratio": _flt(49),
                "avg_price": _flt(51),
                "div_yield": _flt(64),
                "out_vol": out_v,
                "in_vol": in_v,
                "out_pct": round(out_v / tot_oi * 100.0, 1) if tot_oi > 0 else None,
                "bids": [
                    {"p": _flt(9), "v": int(_flt(10) or 0)},
                    {"p": _flt(11), "v": int(_flt(12) or 0)},
                    {"p": _flt(13), "v": int(_flt(14) or 0)},
                ],
                "asks": [
                    {"p": _flt(19), "v": int(_flt(20) or 0)},
                    {"p": _flt(21), "v": int(_flt(22) or 0)},
                    {"p": _flt(23), "v": int(_flt(24) or 0)},
                ],
            }

        peers_out = []
        for p in peer_defs:
            pfs = parsed_q.get(p["tx"])
            if pfs:
                try:
                    peers_out.append({
                        "symbol": p["symbol"],
                        "name": p["name"],
                        "price": float(pfs[3]) if pfs[3] else None,
                        "pct_chg": float(pfs[32]) if pfs[32] else None,
                    })
                except Exception:
                    pass
        res["peers"] = peers_out
    except Exception:
        pass

    # 4. 生成简洁盘中量价自动解读短句
    notes = []
    q = res["quote"]
    if q.get("price") and q.get("avg_price") and q["avg_price"] > 0:
        diff_avg = (q["price"] / q["avg_price"] - 1.0) * 100.0
        if diff_avg >= 0.3:
            notes.append(f"稳在分时均价({q['avg_price']:.2f})上方 +{diff_avg:.2f}%")
        elif diff_avg <= -0.3:
            notes.append(f"压在分时均价({q['avg_price']:.2f})下方 {diff_avg:.2f}%")
        else:
            notes.append(f"贴近分时均价({q['avg_price']:.2f})拉锯")
    if res["early12_vol_pct"] is not None and res["early12_vol_pct"] >= 48.0:
        notes.append(f"开盘前12分钟占全天量 {res['early12_vol_pct']}%（前高后缩水）")
    if q.get("out_pct") is not None:
        if q["out_pct"] >= 56:
            notes.append(f"主动买盘占优(外盘{q['out_pct']}%)")
        elif q["out_pct"] <= 44:
            notes.append(f"主动卖盘偏重(内盘{100 - q['out_pct']:.1f}%)")
    if res["peers"] and q.get("pct_chg") is not None:
        p_pcts = [x["pct_chg"] for x in res["peers"] if x.get("pct_chg") is not None]
        if p_pcts:
            p_avg = sum(p_pcts) / len(p_pcts)
            if q["pct_chg"] >= 2.0 and p_avg <= -0.3:
                res["peer_note"] = "⚠️ 同行普遍走弱·孤立拉升防诱多"
            elif q["pct_chg"] <= -0.8 and p_avg >= 1.0:
                res["peer_note"] = "同行走强·本股缩量掉队"
    res["intraday_summary"] = notes

    _DINGPAN_INTRADAY_CACHE[ck] = (now_ts, res)
    return res


def _is_cn_trading_time() -> bool:
    now = datetime.now(CST)
    if now.weekday() >= 5:
        return False
    hm = now.hour * 60 + now.minute
    return (9 * 60 + 15 <= hm <= 11 * 60 + 35) or (12 * 60 + 55 <= hm <= 15 * 60 + 5)


def _load_dingpan_live(force: bool = False, tx_override: dict | None = None) -> dict:
    """Fast 5-second live polling: Tencent 5s primary + Sina 10s verify/failover + 0 Hithink calls."""
    now_ts = time.time()
    cached_data = _DINGPAN_LIVE_CACHE.get("data")
    if (not force) and tx_override is None and cached_data is not None and (now_ts - float(_DINGPAN_LIVE_CACHE.get("ts") or 0.0)) < 4.0:
        return {**cached_data, "from_cache": True}

    wl_doc = _read_json(WATCHLIST_FILE, {"items": []})
    wl_items = wl_doc.get("items") or []
    pb_raw = _read_json(PLAYBOOK_FILE, {})
    dp_cfg = analyzer.get_dingpan_config()
    breadth_doc = _read_json(META / "market_breadth_latest.json", {})
    if not breadth_doc:
        ov_b = (_read_json(META / "overview_cache.json", {})).get("market_breadth") or {}
        breadth_doc = ov_b if isinstance(ov_b, dict) else {}

    idx_defs = [("000001", "上证指数"), ("000300", "沪深300"), ("399006", "创业板指"), ("000688", "科创50")]
    qcodes = [_qt_code(sym, is_index=True, market="CN") for sym, _ in idx_defs]
    scodes = [_sina_code(sym, is_index=True, market="CN") for sym, _ in idx_defs]
    wl_qmap = {}
    wl_smap = {}
    for it in wl_items:
        mk = str(it.get("market") or "CN").upper()
        sym = str(it.get("symbol") or "").strip().upper()
        if not sym:
            continue
        qc = _qt_code(sym, is_index=False, market=mk)
        sc = _sina_code(sym, is_index=False, market=mk)
        wl_qmap[(mk, sym)] = qc
        wl_smap[(mk, sym)] = sc
        if qc not in qcodes:
            qcodes.append(qc)
        if sc not in scodes:
            scodes.append(sc)

    # Layer 1: Tencent 5s primary (with 3-fail 60s cooldown fuse)
    tx_cd = _SRC_COOLDOWN["tencent"]
    tx_in_cd = (tx_override is None) and (now_ts < float(tx_cd["until"] or 0.0))
    if tx_override is not None:
        tx_quotes = dict(tx_override)
    elif tx_in_cd:
        tx_quotes = {}
    else:
        tx_quotes = _fetch_qt_batch(qcodes)
        if tx_quotes:
            tx_cd["fails"] = 0
            tx_cd["until"] = 0.0
        else:
            tx_cd["fails"] = int(tx_cd.get("fails") or 0) + 1
            if tx_cd["fails"] >= 3:
                tx_cd["until"] = now_ts + 60.0
    tx_incomplete = len(tx_quotes) < len(qcodes)

    # Layer 2: Sina 10s cross-verify & instant failover (with 3-fail 60s cooldown fuse)
    sn_cd = _SRC_COOLDOWN["sina"]
    sn_in_cd = (now_ts < float(sn_cd["until"] or 0.0))
    need_sina = (not sn_in_cd) and (force or tx_incomplete or ((now_ts - float(_SINA_VERIFY_CACHE.get("ts") or 0.0)) >= 9.5))
    if need_sina:
        sq = _fetch_sina_batch(scodes)
        if sq:
            sn_cd["fails"] = 0
            sn_cd["until"] = 0.0
            _SINA_VERIFY_CACHE["ts"] = now_ts
            _SINA_VERIFY_CACHE["map"] = sq
            _SINA_VERIFY_CACHE["at"] = datetime.now(CST).strftime("%H:%M:%S")
        else:
            sn_cd["fails"] = int(sn_cd.get("fails") or 0) + 1
            if sn_cd["fails"] >= 3:
                sn_cd["until"] = now_ts + 60.0
    sn_quotes = _SINA_VERIFY_CACHE.get("map") or {}
    sn_at = _SINA_VERIFY_CACHE.get("at") or ""

    verified_cnt = 0
    failover_cnt = 0
    divergent_syms: list[dict] = []

    def _merge_quote(qc: str, sc: str, label: str) -> dict:
        nonlocal verified_cnt, failover_cnt
        qt = tx_quotes.get(qc) or {}
        qs = sn_quotes.get(sc) or {}
        if qt.get("price") is not None:
            merged = dict(qt)
            merged["quote_source"] = "tencent"
            if qs.get("price") is not None and float(qt["price"]) > 0:
                diff_pct = abs(float(qt["price"]) - float(qs["price"])) / float(qt["price"]) * 100.0
                merged["sina_price"] = qs["price"]
                merged["price_diff_pct"] = round(diff_pct, 3)
                if diff_pct <= 0.35:
                    merged["price_verified"] = True
                    verified_cnt += 1
                else:
                    merged["price_verified"] = False
                    merged["price_divergent"] = True
                    divergent_syms.append({
                        "label": label, "tx": qt["price"], "sina": qs["price"], "diff_pct": round(diff_pct, 2),
                    })
            return merged
        if qs.get("price") is not None:
            merged = dict(qs)
            merged["quote_source"] = "sina_failover"
            failover_cnt += 1
            return merged
        return {}

    indices_live = []
    for sym, nm in idx_defs:
        q = _merge_quote(_qt_code(sym, True, "CN"), _sina_code(sym, True, "CN"), nm)
        indices_live.append({
            "symbol": sym, "name": q.get("name") or nm,
            "close": q.get("price"), "pct_chg": q.get("pct_chg"),
            "open": q.get("open"), "high": q.get("high"), "low": q.get("low"),
            "amount_yi": q.get("amount_yi"), "time": q.get("time") or "",
            "quote_source": q.get("quote_source"),
        })

    wl_live = []
    for it in wl_items:
        mk = str(it.get("market") or "CN").upper()
        sym = str(it.get("symbol") or "").strip().upper()
        nm = it.get("name") or sym
        q = _merge_quote(wl_qmap.get((mk, sym), ""), wl_smap.get((mk, sym), ""), f"{sym}{nm}")
        wl_live.append({
            "market": mk, "symbol": sym, "name": nm or q.get("name") or sym,
            "dingpan": bool(it.get("dingpan", False)),
            "close": q.get("price"), "pct_chg": q.get("pct_chg"),
            "open": q.get("open"), "high": q.get("high"), "low": q.get("low"),
            "amount_yi": q.get("amount_yi"), "turnover_pct": q.get("turnover_pct"),
            "time": q.get("time") or "",
            "quote_source": q.get("quote_source"),
            "price_verified": q.get("price_verified"),
            "price_diff_pct": q.get("price_diff_pct"),
        })

    board = _build_dingpan_board(indices_live, breadth_doc, pb_raw, dp_cfg, wl_live)
    # Read-only slow-layer & Hithink quota summaries (ZERO external API calls here!)
    slow_doc = _read_json(META / "intraday_slow_latest.json", {})
    hq_doc = _read_json(META / "hithink_quota_state.json", {})
    calls_used = int(hq_doc.get("calls") or 0)
    soft_cap = int(hq_doc.get("soft_cap") or 300)

    quote_health = {
        "primary": "tencent_5s",
        "primary_ok": len(tx_quotes),
        "expected": len(qcodes),
        "sina_10s_ok": len(sn_quotes),
        "sina_checked_at": sn_at,
        "verified_count": verified_cnt,
        "failover_count": failover_cnt,
        "active_mode": "sina_failover" if (failover_cnt > 0 and len(tx_quotes) == 0) else ("dual_partial_failover" if failover_cnt > 0 else "tencent_sina_dual"),
        "divergent": divergent_syms,
        "tx_cooldown_sec": max(0, int(round(float(_SRC_COOLDOWN["tencent"]["until"] or 0.0) - now_ts))),
        "sina_cooldown_sec": max(0, int(round(float(_SRC_COOLDOWN["sina"]["until"] or 0.0) - now_ts))),
    }
    slow_summary = {
        "ok": bool(slow_doc.get("ok")),
        "updated_at": slow_doc.get("updated_at"),
        "slot": slow_doc.get("slot"),
        "ai_triggered": bool(slow_doc.get("ai_triggered")),
        "ai_reason": slow_doc.get("ai_reason") or "",
        "hithink_called": bool(slow_doc.get("hithink_called")),
        "dynamic_note": slow_doc.get("dynamic_note") or "",
        "limit_stats": slow_doc.get("limit_stats"),
        "alert_hits": (slow_doc.get("alert_hits") or [])[:5],
    }
    hithink_quota = {
        "date": hq_doc.get("date"),
        "calls": calls_used,
        "soft_cap": soft_cap,
        "remaining": max(0, soft_cap - calls_used),
        "daily_limited": bool(hq_doc.get("daily_limited")),
    }
    board["watchlist_pills"] = [
        {"market": str(it.get("market") or "CN").upper(), "symbol": str(it.get("symbol") or "").upper(), "name": it.get("name") or it.get("symbol"), "dingpan": bool(it.get("dingpan", False))}
        for it in wl_items if it.get("symbol")
    ]
    board["quote_health"] = quote_health
    board["slow_layer"] = slow_summary
    board["hithink_quota"] = hithink_quota

    payload = {
        "ok": True,
        "server_time": datetime.now(CST).strftime("%H:%M:%S"),
        "is_trading_time": _is_cn_trading_time(),
        "poll_interval_sec": 5,
        "quotes_count": len(tx_quotes) + failover_cnt,
        "from_cache": False,
        "quote_health": quote_health,
        "slow_layer": slow_summary,
        "hithink_quota": hithink_quota,
        "dingpan_board": board,
    }
    if tx_override is None:
        _DINGPAN_LIVE_CACHE["ts"] = now_ts
        _DINGPAN_LIVE_CACHE["data"] = payload
    return payload

def _load_overview() -> dict:
    wl_doc = _read_json(WATCHLIST_FILE, {"items": []})
    strat_doc = _read_json(STRATEGIES_FILE, {"strategies": []})
    dual = _read_json(META / "dual_check_latest.json", {})
    wd = _read_json(META / "watchdog_status.json", {})
    lat = _read_json(META / "news_latency_latest.json", {})
    fut_all, fut_movers, fut_updated = _load_futures_with_trend()
    fut_alerts = [x for x in fut_movers if abs(float(x.get("pct_chg") or 0)) >= 0.8][:8]
    if len(fut_alerts) < 6:
        fut_alerts = fut_movers[:6]

    macro_doc = _read_json(META / "macro_latest.json", {"items": []})
    macro_items = macro_doc.get("items") or []
    CORE_MACRO_KEYS = ("CN10Y", "US10Y", "CN_US_10Y_SPREAD", "US_10Y_2Y_SPREAD", "CN_LPR1Y", "CN_LPR5Y", "CN_PMI_MFG")
    macro_core = [x for x in macro_items if x.get("key") in CORE_MACRO_KEYS]
    macro_stale_cnt = sum(1 for x in macro_items if x.get("check_status") == "stale_warn")
    ipo_doc = _read_json(META / "ipo_latest.json", {"items": []})
    sec_doc = _read_json(META / "sectors_latest.json", {"hot": [], "core": []})
    nt_etf_doc = _read_json(META / "nt_etf_matrix.json", {"items": []})
    tepper_doc = _read_json(META / "tepper_13f_latest.json", {})
    smart_doc = _read_json(META / "smart_holders_latest.json", {})
    erp_doc = _read_json(META / "hs300_erp_latest.json", {})
    repo_doc = _read_json(META / "repo_rates_latest.json", {})
    cninfo_doc = _read_json(META / "cninfo_latest.json", {})

    gm_list = _load_market_group(GLOBAL_MARKETS)
    # Overlay verified live quote (exact daily pct_chg & trade date) from global_indices_latest.json
    gi_doc = _read_json(META / "global_indices_latest.json", {"items": []})
    gi_map = {(x.get("market"), x.get("symbol")): x for x in (gi_doc.get("items") or [])}
    today_d = datetime.now(CST).date()
    for it in gm_list:
        live = gi_map.get((it["market"], it["symbol"]))
        if live and live.get("close") is not None:
            it["close"] = live["close"]
            it["pct_chg"] = live.get("pct_chg")
            it["date"] = live.get("date") or it["date"]
            try:
                sd = (today_d - datetime.strptime(str(it["date"])[:10], "%Y-%m-%d").date()).days
                it["stale_days"] = sd
                it["stale_warn"] = bool(sd > 4)
            except Exception:
                pass
    # Hide chronically stale VIX (>4d) from primary board unless fresh; count any stale non-VIX global index
    gm_display = [x for x in gm_list if not (x["symbol"] == "VIX" and x.get("stale_warn"))]
    gm_stale_cnt = sum(1 for x in gm_display if x.get("stale_warn"))
    long_cycle_doc = _read_json(META / "long_cycle_latest.json", {})
    breadth_doc = _get_market_breadth()
    fx_pairs_list = _load_market_group(FX_KEY_PAIRS)
    etf_ratio_doc = _load_etf_ratio_summary()
    three_raw = _read_json(META / "three_layer_latest.json", {})
    try:
        three_layer_doc = _build_three_layer_board(
            erp_doc, long_cycle_doc, repo_doc, macro_core,
            fx_pairs_list, etf_ratio_doc, smart_doc, gm_display,
            breadth_doc, three_raw,
        )
    except Exception as _tl_err:
        three_layer_doc = {"ok": False, "error": str(_tl_err)}
    wl_items_raw = wl_doc.get("items") or []
    wl_enriched = _enrich_watchlist(wl_items_raw)
    wl_news_match = analyzer.match_watchlist_news(wl_items_raw, max_per_stock=3) if wl_items_raw else {}
    indices_list = _load_indices()
    sec_hot_list = sec_doc.get("hot") or []
    sec_core_list = sec_doc.get("core") or []
    pb_raw = _read_json(PLAYBOOK_FILE, {})
    dp_cfg = analyzer.get_dingpan_config()
    try:
        sector_board_doc = _enrich_sectors_overview(sec_hot_list, sec_core_list, indices_list, wl_enriched, wl_news_match)
    except Exception as _sb_err:
        sector_board_doc = {"ok": False, "error": str(_sb_err), "items": [], "summary": {}}
    try:
        dingpan_board_doc = _build_dingpan_board(indices_list, breadth_doc, pb_raw, dp_cfg, wl_enriched)
    except Exception as _db_err:
        dingpan_board_doc = {"ok": False, "error": str(_db_err)}
    return {
        "updated_at": _now_iso(),
        "paused_all": PAUSE_ALL_FLAG.exists(),
        "indices": indices_list,
        "nt_etf_matrix": nt_etf_doc,
        "tepper_13f": tepper_doc,
        "smart_holders": smart_doc,
        "hs300_erp": erp_doc,
        "long_cycle": long_cycle_doc,
        "market_breadth": breadth_doc,
        "three_layer": three_layer_doc,
        "sector_board": sector_board_doc,
        "tail_radar": _read_json(META / "tail_radar_latest.json", {}),
        "dingpan_board": dingpan_board_doc,
        "repo_rates": repo_doc,
        "cninfo": cninfo_doc,
        "sectors_hot": sec_hot_list,
        "sectors_core": sec_core_list,
        "global_markets": gm_display,
        "global_stale_count": gm_stale_cnt,
        "fx_pairs": fx_pairs_list,
        "futures_updated_at": fut_updated,
        "futures_alerts": fut_alerts,
        "futures_all": fut_all,
        "watchlist": wl_enriched,
        "watchlist_verify": _read_json(META / "watchlist_verify_latest.json", {}),
        "etf_ratio": etf_ratio_doc,
        "etf_radar": _load_etf_radar_live(),
        "overlap": _load_overlap_summary(),
        "strategies": strat_doc.get("strategies") or [],
        "strategies_count": len(strat_doc.get("strategies") or []),
        "strategies_enabled": sum(1 for s in (strat_doc.get("strategies") or []) if s.get("enabled")),
        "feishu_push": strat_doc.get("feishu_push", {"enabled": False, "status": "paused_placeholder"}),
        "ai_cards": _read_json(META / "ai_cards.json", {}),
        "ai_usage": analyzer.get_usage(),
        "dingpan_config": dp_cfg,
        "dingpan_usage": analyzer.get_dingpan_usage(),
        "playbook_summary": {
            "date": pb_raw.get("date"),
            "generated_at": pb_raw.get("generated_at"),
            "dingpan_count": pb_raw.get("dingpan_count", 0),
            "total_count": pb_raw.get("total_count", 0),
            "market_playbook": pb_raw.get("market_playbook") or {},
            "dingpan_stocks": [s for s in (pb_raw.get("stocks") or []) if s.get("dingpan")],
        },
        "macro_fresh": macro_core,
        "macro_stale_count": macro_stale_cnt,
        "macro_updated_at": macro_doc.get("updated_at"),
        "ipo_summary": {
            "updated_at": ipo_doc.get("updated_at"),
            "upcoming_count": ipo_doc.get("upcoming_count", 0),
            "items": (ipo_doc.get("items") or [])[:12],
        },
        "health_summary": {
            "dual_ok": bool((dual.get("api") or {}).get("ok")) and gm_stale_cnt == 0,
            "global_stale_count": gm_stale_cnt,
            "multi_source_ok": (dual.get("api") or {}).get("multi_source_ok"),
            "match_ok": (dual.get("api") or {}).get("match_ok"),
            "db_match_ok": (dual.get("api") or {}).get("db_match_ok"),
            "ext_sources_live": (dual.get("api") or {}).get("ext_sources_live") or [],
            "dual_at": dual.get("at"),
            "watchdog_at": wd.get("at"),
            "load1": wd.get("load1"),
            "active_locks": len(wd.get("active_locks") or []),
            "news_latency": lat.get("sources") or {},
            "hithink_state": _load_hithink_status().get("state"),
            "hithink_label": _load_hithink_status().get("label"),
            "sources_dual_calibrated": (_read_json(META / "source_calibration_latest.json", {}).get("summary") or {}).get("dual_calibrated"),
            "sources_total": (_read_json(META / "source_calibration_latest.json", {}).get("summary") or {}).get("total_domains"),
            "sources_warn": (_read_json(META / "source_calibration_latest.json", {}).get("summary") or {}).get("warn_or_degraded"),
            "zt_count": (((_read_json(META / "ashare_special_latest.json", {}).get("limit_pools") or {}).get("data") or {}).get("zt_count")),
            "dt_count": (((_read_json(META / "ashare_special_latest.json", {}).get("limit_pools") or {}).get("data") or {}).get("dt_count")),
            "seal_rate": (((_read_json(META / "ashare_special_latest.json", {}).get("limit_pools") or {}).get("data") or {}).get("seal_rate")),
            "special_source": ((_read_json(META / "ashare_special_latest.json", {}).get("limit_pools") or {}).get("active_source")),
        },
        "ashare_special": _read_json(META / "ashare_special_latest.json", {}),
        "source_calibration_summary": (_read_json(META / "source_calibration_latest.json", {}).get("summary") or {}),
        "hot_policy_news": _score_hot_policy_news(6),
        "hot_topics": _read_json(META / "hot_topics_tracker.json", {}),
        "hot_topics_analysis": _read_json(META / "hot_topics_analysis.json", {}),
        "watchlist_news_match": wl_news_match,
    }


_ETF_RADAR_CACHE = {"ts": 0.0, "data": {}}
_ETF_AVG20_CACHE = {"ts": 0.0, "map": {}}
_LIVE_QT_CACHE = {"ts": 0.0, "map": {}}
_DINGPAN_LIVE_CACHE = {"ts": 0.0, "data": None}
_SINA_VERIFY_CACHE = {"ts": 0.0, "map": {}, "at": ""}
_SRC_COOLDOWN = {
    "tencent": {"fails": 0, "until": 0.0},
    "sina": {"fails": 0, "until": 0.0},
}

BROAD_ETFS_25 = [
    ("510300", "沪深300ETF", "沪深300"),
    ("510310", "沪深300ETF易方达", "沪深300"),
    ("510330", "沪深300ETF华夏", "沪深300"),
    ("159919", "沪深300ETF嘉实", "沪深300"),
    ("510050", "上证50ETF", "上证50"),
    ("510710", "上证50ETF博时", "上证50"),
    ("510800", "上证50ETF建信", "上证50"),
    ("510500", "中证500ETF", "中证500"),
    ("512500", "中证500ETF华夏", "中证500"),
    ("159922", "中证500ETF嘉实", "中证500"),
    ("588000", "科创50ETF", "科创50"),
    ("588080", "科创50ETF易方达", "科创50"),
    ("588050", "科创ETF工银", "科创50"),
    ("588090", "科创50ETF华安", "科创50"),
    ("512100", "中证1000ETF", "中证1000"),
    ("159845", "中证1000ETF华夏", "中证1000"),
    ("159629", "中证1000ETF嘉实", "中证1000"),
    ("159915", "创业板ETF", "创业板"),
    ("159977", "创业板ETF天弘", "创业板"),
    ("159948", "创业板ETF南方", "创业板"),
    ("510180", "上证180ETF", "其他宽基"),
    ("159949", "创业板50ETF", "创业板"),
    ("510760", "上证综指ETF", "其他宽基"),
    ("515800", "中证800ETF", "其他宽基"),
    ("159901", "深证100ETF", "其他宽基"),
]


def _qt_code(sym: str, is_index: bool = False, market: str = "CN") -> str:
    m = str(market or "CN").upper()
    s = str(sym or "").strip()
    if m == "HK":
        return "hk" + s.zfill(5) if s.isdigit() else "hk" + s
    if m == "US":
        return "us" + s.upper()
    if is_index:
        return ("sz" if s.startswith("399") else "sh") + s
    if s.startswith(("4", "8", "92")):
        return "bj" + s
    if s.startswith(("5", "6", "9")):
        return "sh" + s
    return "sz" + s


def _fetch_qt_batch(codes: list[str]) -> dict[str, dict]:
    if not codes:
        return {}
    out: dict[str, dict] = {}
    try:
        req = urllib.request.Request(
            "https://qt.gtimg.cn/q=" + ",".join(codes),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36", "Referer": "https://finance.qq.com/"},
        )
        with urllib.request.urlopen(req, timeout=3.0) as resp:
            raw = resp.read().decode("gbk", errors="ignore")
        for line in raw.splitlines():
            if '="' not in line:
                continue
            key, rest = line.split('="', 1)
            qcode = key.split("_")[-1].strip()
            parts = rest.split('"', 1)[0].split("~")
            if len(parts) < 38:
                continue
            def _f(idx):
                try:
                    return float(parts[idx]) if (len(parts) > idx and parts[idx] not in ("", None)) else None
                except Exception:
                    return None
            price = _f(3) or 0.0
            prev = _f(4) or 0.0
            op = _f(5)
            hi = _f(33)
            lo = _f(34)
            pct = _f(32)
            if pct is None and prev:
                pct = round((price - prev) / prev * 100.0, 2)
            raw_amt = _f(37)
            if raw_amt is not None:
                amt_yi = round(raw_amt / 1e8, 2) if qcode.startswith(("hk", "us")) else round(raw_amt / 10000.0, 2)
            else:
                amt_yi = None
            turn = _f(38)
            out[qcode] = {
                "name": parts[1],
                "price": round(price, 3) if price else None,
                "prev_close": round(prev, 3) if prev else None,
                "open": round(op, 3) if op else None,
                "high": round(hi, 3) if hi else None,
                "low": round(lo, 3) if lo else None,
                "pct_chg": round(pct, 2) if pct is not None else None,
                "amount_yi": amt_yi,
                "turnover_pct": round(turn, 2) if turn is not None else None,
                "time": parts[30] if len(parts) > 30 else "",
            }
    except Exception:
        pass
    return out


def _sina_code(sym: str, is_index: bool = False, market: str = "CN") -> str:
    m = str(market or "CN").upper()
    s = str(sym or "").strip()
    if m == "HK":
        return "rt_hk" + (s.zfill(5) if s.isdigit() else s)
    if m == "US":
        return "gb_" + s.lower()
    if is_index:
        return ("sz" if s.startswith("399") else "sh") + s
    if s.startswith(("4", "8", "92")):
        return "bj" + s
    if s.startswith(("5", "6", "9")):
        return "sh" + s
    return "sz" + s


def _fetch_sina_batch(codes: list[str]) -> dict[str, dict]:
    """Secondary real-time quote source (10s verification + instant failover)."""
    if not codes:
        return {}
    out: dict[str, dict] = {}
    try:
        req = urllib.request.Request(
            "https://hq.sinajs.cn/list=" + ",".join(codes),
            headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"},
        )
        with urllib.request.urlopen(req, timeout=3.0) as resp:
            raw = resp.read().decode("gbk", errors="ignore")
        for line in raw.splitlines():
            if '="' not in line:
                continue
            key_part, rest = line.split('="', 1)
            scode = key_part.split("hq_str_")[-1].strip()
            body = rest.split('"', 1)[0]
            if not body:
                continue
            f = body.split(",")
            def _sf(idx):
                try:
                    return float(f[idx]) if (len(f) > idx and f[idx] not in ("", None)) else None
                except Exception:
                    return None
            if scode.startswith("rt_hk") and len(f) >= 10:
                price = _sf(6)
                prev = _sf(3)
                pct = _sf(8)
                if pct is None and price is not None and prev:
                    pct = round((price - prev) / prev * 100.0, 2)
                out[scode] = {
                    "name": f[1] or f[0],
                    "price": round(price, 3) if price else None,
                    "prev_close": round(prev, 3) if prev else None,
                    "open": round(_sf(2), 3) if _sf(2) else None,
                    "high": round(_sf(4), 3) if _sf(4) else None,
                    "low": round(_sf(5), 3) if _sf(5) else None,
                    "pct_chg": round(pct, 2) if pct is not None else None,
                    "amount_yi": round(_sf(11) / 1e8, 2) if _sf(11) is not None else None,
                    "turnover_pct": None,
                    "time": f"{f[17]} {f[18]}" if len(f) > 18 else "",
                }
            elif scode.startswith("gb_") and len(f) >= 8:
                price = _sf(1)
                pct = _sf(2)
                chg = _sf(4)
                prev = (price - chg) if (price is not None and chg is not None) else None
                out[scode] = {
                    "name": f[0],
                    "price": round(price, 3) if price else None,
                    "prev_close": round(prev, 3) if prev else None,
                    "open": round(_sf(5), 3) if _sf(5) else None,
                    "high": round(_sf(6), 3) if _sf(6) else None,
                    "low": round(_sf(7), 3) if _sf(7) else None,
                    "pct_chg": round(pct, 2) if pct is not None else None,
                    "amount_yi": None,
                    "turnover_pct": None,
                    "time": f[3] if len(f) > 3 else "",
                }
            elif len(f) >= 10:
                op = _sf(1)
                prev = _sf(2)
                price = _sf(3)
                hi = _sf(4)
                lo = _sf(5)
                amt = _sf(9)
                pct = round((price - prev) / prev * 100.0, 2) if (price is not None and prev) else None
                out[scode] = {
                    "name": f[0],
                    "price": round(price, 3) if price else None,
                    "prev_close": round(prev, 3) if prev else None,
                    "open": round(op, 3) if op else None,
                    "high": round(hi, 3) if hi else None,
                    "low": round(lo, 3) if lo else None,
                    "pct_chg": pct,
                    "amount_yi": round(amt / 1e8, 2) if amt is not None else None,
                    "turnover_pct": None,
                    "time": f"{f[30]} {f[31]}" if len(f) > 31 else "",
                }
    except Exception:
        pass
    return out


def _trading_elapsed_minutes() -> int:
    now = datetime.now(CST)
    if now.weekday() >= 5:
        return 240
    hm = now.hour * 60 + now.minute
    if hm < 9 * 60 + 30:
        return 240
    if hm <= 11 * 60 + 30:
        return max(1, hm - (9 * 60 + 30))
    if hm < 13 * 60:
        return 120
    if hm <= 15 * 60:
        return min(240, 120 + (hm - 13 * 60))
    return 240


def _get_etf_avg20() -> dict[str, float]:
    import time as _time
    now = _time.time()
    if now - _ETF_AVG20_CACHE["ts"] < 600 and _ETF_AVG20_CACHE["map"]:
        return _ETF_AVG20_CACHE["map"]
    avg_map: dict[str, float] = {}
    if not DB.exists():
        return avg_map
    con = _ro_con()
    try:
        for sym, _, _ in BROAD_ETFS_25:
            rows = con.execute(
                "SELECT amount FROM bars_daily WHERE market='CN' AND symbol=? ORDER BY date DESC LIMIT 20",
                (sym,),
            ).fetchall()
            vals = [float(r[0]) / 1e8 for r in rows if r[0] and float(r[0]) > 0]
            if vals:
                avg_map[sym] = round(sum(vals) / len(vals), 2)
        _ETF_AVG20_CACHE["ts"] = now
        _ETF_AVG20_CACHE["map"] = avg_map
    except Exception:
        pass
    finally:
        con.close()
    return avg_map


def _load_etf_radar_live() -> dict:
    import time as _time
    now = _time.time()
    if now - _ETF_RADAR_CACHE["ts"] < 60 and _ETF_RADAR_CACHE["data"]:
        return _ETF_RADAR_CACHE["data"]

    codes = [_qt_code(sym, False) for sym, _, _ in BROAD_ETFS_25]
    live = _fetch_qt_batch(codes)
    avg_map = _get_etf_avg20()
    elapsed = _trading_elapsed_minutes()
    pace_mul = 240.0 / max(1, elapsed) if elapsed < 240 else 1.0

    items = []
    groups: dict[str, dict] = {}
    total_amt = 0.0
    burst_amt = 0.0
    burst_cnt = 0
    main_active = 0
    ratio_sum = 0.0
    ratio_cnt = 0

    for sym, name, grp in BROAD_ETFS_25:
        q = live.get(_qt_code(sym, False)) or {}
        amt = q.get("amount_yi")
        avg20 = avg_map.get(sym)
        paced_amt = round(amt * pace_mul, 2) if amt is not None else None
        vol_ratio = round(paced_amt / avg20, 2) if (paced_amt is not None and avg20 and avg20 > 0) else None
        is_burst = bool(vol_ratio is not None and vol_ratio >= 1.8)
        if amt is not None:
            total_amt += amt
            if is_burst:
                burst_amt += amt
                burst_cnt += 1
                if grp in ("沪深300", "上证50", "科创50", "创业板"):
                    main_active += 1
        if vol_ratio is not None:
            ratio_sum += vol_ratio
            ratio_cnt += 1
        it = {
            "symbol": sym, "name": q.get("name") or name, "group": grp,
            "price": q.get("price"), "pct_chg": q.get("pct_chg"),
            "amount_yi": amt, "avg20_yi": avg20, "vol_ratio": vol_ratio,
            "is_burst": is_burst,
        }
        items.append(it)
        g = groups.setdefault(grp, {"group": grp, "count": 0, "amount_yi": 0.0, "burst_cnt": 0})
        g["count"] += 1
        if amt is not None:
            g["amount_yi"] = round(g["amount_yi"] + amt, 2)
        if is_burst:
            g["burst_cnt"] += 1

    items.sort(key=lambda x: (x.get("vol_ratio") or 0.0, x.get("amount_yi") or 0.0), reverse=True)
    grp_list = sorted(groups.values(), key=lambda x: x["amount_yi"], reverse=True)

    burst_share = (burst_amt / total_amt) if total_amt > 0 else 0.0
    breadth = burst_cnt / len(BROAD_ETFS_25)
    main_force = min(1.0, main_active / 6.0)
    avg_vr = (ratio_sum / ratio_cnt) if ratio_cnt > 0 else 1.0
    vol_boost = max(0.0, min(1.0, (avg_vr - 1.0) / 1.2))
    score = round(100 * (
        0.38 * min(1.0, burst_share / 0.30)
        + 0.27 * min(1.0, breadth / 0.40)
        + 0.22 * main_force
        + 0.13 * vol_boost
    ))
    score = max(0, min(100, score))
    if score <= 24:
        label = "静默观望"
    elif score <= 49:
        label = "零星异动"
    elif score <= 74:
        label = "温和托底"
    elif score <= 89:
        label = "明显扫货"
    else:
        label = "放量强托"

    res = {
        "updated_at": _now_iso(),
        "count": len(items),
        "elapsed_min": elapsed,
        "intraday_paced": elapsed < 240,
        "total_amt_yi": round(total_amt, 1),
        "burst_cnt": burst_cnt,
        "radar_score": score,
        "radar_label": label,
        "groups": grp_list,
        "items": items,
    }
    _ETF_RADAR_CACHE["ts"] = now
    _ETF_RADAR_CACHE["data"] = res
    return res


def _get_live_market_ctx(ref_sym: str) -> dict:
    import time as _time
    now = _time.time()
    if now - _LIVE_QT_CACHE["ts"] > 20 or not _LIVE_QT_CACHE["map"]:
        codes = [_qt_code("000001", True), _qt_code("399001", True), _qt_code("399006", True), _qt_code("000688", True)]
        _LIVE_QT_CACHE["map"] = _fetch_qt_batch(codes)
        _LIVE_QT_CACHE["ts"] = now
    m = _LIVE_QT_CACHE["map"]
    sh = m.get(_qt_code("000001", True)) or {}
    sz = m.get(_qt_code("399001", True)) or {}
    ref = m.get(_qt_code(ref_sym, True)) or sh
    tot_amt = round((sh.get("amount_yi") or 0) + (sz.get("amount_yi") or 0), 1)
    return {"ref": ref, "sh": sh, "total_amt_yi": tot_amt if tot_amt > 0 else None}


def _calc_stock_trend_ctx(con: sqlite3.Connection, market: str, symbol: str) -> dict:
    if symbol.startswith(("300", "301")):
        ref_sym, ref_name = "399006", "创业板指"
    elif symbol.startswith("688"):
        ref_sym, ref_name = "000688", "科创50"
    else:
        ref_sym, ref_name = "000001", "上证指数"

    srows = con.execute(
        "SELECT date, close, amount FROM bars_daily WHERE market=? AND symbol=? ORDER BY date DESC LIMIT 25",
        (market, symbol),
    ).fetchall()
    irows = con.execute(
        "SELECT date, close FROM bars_daily WHERE market='CN_INDEX' AND symbol=? ORDER BY date DESC LIMIT 10",
        (ref_sym,),
    ).fetchall()

    # Live overlay for intraday accuracy (0 DB writes)
    mkt_ctx = _get_live_market_ctx(ref_sym)
    stk_live = _fetch_qt_batch([_qt_code(symbol, False)]).get(_qt_code(symbol, False)) or {}
    ref_live = mkt_ctx["ref"] or {}

    stk_pct1 = stk_live.get("pct_chg")
    if stk_pct1 is None and len(srows) >= 2 and srows[1][1]:
        stk_pct1 = round((srows[0][1] - srows[1][1]) / srows[1][1] * 100, 2)
    idx_pct1 = ref_live.get("pct_chg")
    if idx_pct1 is None and len(irows) >= 2 and irows[1][1]:
        idx_pct1 = round((irows[0][1] - irows[1][1]) / irows[1][1] * 100, 2)

    alpha_1d = round(stk_pct1 - idx_pct1, 2) if (stk_pct1 is not None and idx_pct1 is not None) else None

    # 5-day relative strength
    stk_pct5 = round((srows[0][1] - srows[5][1]) / srows[5][1] * 100, 2) if (len(srows) >= 6 and srows[5][1]) else None
    idx_pct5 = round((irows[0][1] - irows[5][1]) / irows[5][1] * 100, 2) if (len(irows) >= 6 and irows[5][1]) else None
    alpha_5d = round(stk_pct5 - idx_pct5, 2) if (stk_pct5 is not None and idx_pct5 is not None) else None

    # Volume comparison
    vol_chg_pct = None
    if stk_live.get("amount_yi") is not None and srows and srows[0][2]:
        prev_yi = float(srows[0][2]) / 1e8
        if prev_yi > 0:
            elapsed = _trading_elapsed_minutes()
            paced = stk_live["amount_yi"] * (240.0 / max(1, elapsed)) if elapsed < 240 else stk_live["amount_yi"]
            vol_chg_pct = round((paced - prev_yi) / prev_yi * 100, 1)
    elif len(srows) >= 2 and srows[0][2] and srows[1][2]:
        vol_chg_pct = round((float(srows[0][2]) - float(srows[1][2])) / float(srows[1][2]) * 100, 1)

    if stk_pct1 is not None and vol_chg_pct is not None:
        if stk_pct1 >= 0.5 and vol_chg_pct >= 15:
            vp_state = "放量走强"
        elif stk_pct1 < 0 and vol_chg_pct <= -10:
            vp_state = "缩量回调"
        elif stk_pct1 < 0 and vol_chg_pct >= 15:
            vp_state = "放量承压"
        elif stk_pct1 >= 0 and vol_chg_pct <= -10:
            vp_state = "缩量企稳"
        else:
            vp_state = "量价平稳"
    else:
        vp_state = "数据不足"

    # MA position
    cur_p = stk_live.get("price") or (float(srows[0][1]) if srows else None)
    closes = [float(r[1]) for r in srows if r[1] is not None]
    ma5 = round(sum(closes[:5]) / 5, 2) if len(closes) >= 5 else None
    ma10 = round(sum(closes[:10]) / 10, 2) if len(closes) >= 10 else None
    ma20 = round(sum(closes[:20]) / 20, 2) if len(closes) >= 20 else None
    if cur_p and ma5 and ma10 and ma20:
        if cur_p > ma5 > ma10 > ma20:
            ma_state = "多头排列"
        elif cur_p >= ma20 and cur_p >= ma5:
            ma_state = "站稳短均线"
        elif cur_p >= ma20:
            ma_state = "MA20上方震荡"
        else:
            ma_state = "跌破MA20偏弱"
    else:
        ma_state = "待积累"

    # Market environment summary
    radar = _load_etf_radar_live()
    r_score = radar.get("radar_score", 0)
    r_label = radar.get("radar_label", "")
    tot_amt = mkt_ctx.get("total_amt_yi")
    if idx_pct1 is not None:
        if idx_pct1 >= 0.6 and (tot_amt is None or tot_amt >= 9000):
            mkt_env = f"大盘偏暖({ref_name} {idx_pct1:+.2f}%)"
        elif idx_pct1 <= -0.6:
            mkt_env = f"大盘偏弱({ref_name} {idx_pct1:+.2f}%)"
        else:
            mkt_env = f"大盘震荡({ref_name} {idx_pct1:+.2f}%)"
    else:
        mkt_env = f"参照{ref_name}"

    # Plain-language logic reference (0 Token)
    parts = [f"{mkt_env}，宽基雷达 {r_score}分({r_label})"]
    if alpha_1d is not None:
        parts.append(f"今日{'跑赢' if alpha_1d >= 0 else '跑输'}大盘 {abs(alpha_1d):.2f}%")
    if alpha_5d is not None:
        parts.append(f"近5日{'超额' if alpha_5d >= 0 else '落后'} {abs(alpha_5d):.2f}%")
    parts.append(f"目前{ma_state}、{vp_state}")
    if ma_state in ("多头排列", "站稳短均线") and (alpha_1d or 0) >= 0:
        advice = "趋势与相对强弱均占优，可继续跟踪观察。"
    elif ma_state == "跌破MA20偏弱" and (alpha_1d or 0) < 0:
        advice = "处于弱势且跑输大盘，暂不急于动手，等待重新站回均线再看。"
    else:
        advice = "处于轮动或震荡区间，结合大盘成交与下方支撑位耐心观察。"

    return {
        "ref_name": ref_name,
        "ref_pct1": idx_pct1,
        "stk_pct1": stk_pct1,
        "alpha_1d": alpha_1d,
        "alpha_5d": alpha_5d,
        "vol_chg_pct": vol_chg_pct,
        "vp_state": vp_state,
        "ma_state": ma_state,
        "ma5": ma5, "ma10": ma10, "ma20": ma20,
        "mkt_env": mkt_env,
        "total_amt_yi": tot_amt,
        "radar_score": r_score,
        "radar_label": r_label,
        "logic_ref": "；".join(parts) + "。" + advice,
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return  # quiet

    def _send_json(self, obj, code: int = 200) -> None:
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_body_json(self) -> dict:
        ln = int(self.headers.get("Content-Length") or "0")
        if ln <= 0:
            return {}
        try:
            return json.loads(self.rfile.read(ln).decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        try:
            if path in ("/", "/index.html"):
                if not INDEX_HTML.exists():
                    self._send_json({"error": "index.html missing"}, 404)
                    return
                data = INDEX_HTML.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if path in ("/dingpan", "/dingpan.html"):
                if not DINGPAN_HTML.exists():
                    self._send_json({"error": "dingpan.html missing"}, 404)
                    return
                data = DINGPAN_HTML.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if path == "/api/overview":
                self._send_json(_load_overview())
                return
            if path == "/api/watchlist":
                wl = _read_json(WATCHLIST_FILE, {"items": []})
                self._send_json({"updated_at": wl.get("updated_at"), "items": _enrich_watchlist(wl.get("items") or [])})
                return
            if path == "/api/stock":
                sym = (qs.get("symbol") or [""])[0]
                mkt = (qs.get("market") or ["CN"])[0]
                if not sym:
                    self._send_json({"error": "symbol required"}, 400)
                    return
                self._send_json(_lookup_stock_detail(mkt, sym))
                return
            if path == "/api/stock/search":
                q = (qs.get("q") or [""])[0].strip()
                items = []
                if q:
                    try:
                        q_url = "https://smartbox.gtimg.cn/s3/?v=2&q=" + urllib.parse.quote(q) + "&t=all"
                        with urllib.request.urlopen(urllib.request.Request(q_url, headers={"User-Agent": "Mozilla/5.0"}), timeout=2.5) as resp:
                            hint = resp.read().decode("utf-8", errors="ignore")
                        if '="' in hint:
                            for c in hint.split('="', 1)[1].split('"', 1)[0].split("^"):
                                ps = c.split("~")
                                if len(ps) >= 5 and ps[0] in ("sh", "sz", "bj", "hk", "us") and ps[4].startswith("GP"):
                                    mkt = "HK" if ps[0] == "hk" else ("US" if ps[0] == "us" else "CN")
                                    sym = ps[1].split(".")[0].upper() if mkt == "US" else ps[1]
                                    nm = ps[2].encode("utf-8").decode("unicode_escape", errors="ignore")
                                    tag = {"CN": "A股", "HK": "港股", "US": "美股"}[mkt]
                                    items.append({"market": mkt, "symbol": sym, "name": nm, "tag": tag})
                                    if len(items) >= 8:
                                        break
                    except Exception:
                        pass
                self._send_json({"q": q, "items": items})
                return
            if path == "/api/stock/kaixin_review":
                sym = (qs.get("symbol") or [""])[0].strip()
                mkt = (qs.get("market") or ["CN"])[0].strip()
                nm = (qs.get("name") or [""])[0].strip()
                if not sym:
                    self._send_json({"error": "symbol required"}, 400)
                    return
                mkt, sym = _normalize_symbol(sym, mkt)
                self._send_json(daily_kaixin_review.sync_stock_review(mkt, sym, nm))
                return
            if path == "/api/strategies":
                doc = _read_json(STRATEGIES_FILE, {"strategies": []})
                self._send_json({
                    **doc,
                    "etf_ratio": _load_etf_ratio_summary(),
                    "overlap": _load_overlap_summary(),
                })
                return
            if path == "/api/news":
                tag = (qs.get("tag") or [""])[0]
                q = (qs.get("q") or [""])[0]
                lim = int((qs.get("limit") or ["60"])[0])
                self._send_json(_load_news(tag=tag, q=q, limit=lim))
                return
            if path == "/api/futures":
                self._send_json(_read_json(META / "futures_latest.json", {"items": []}))
                return
            if path == "/api/ipo":
                self._send_json(_read_json(META / "ipo_latest.json", {"items": []}))
                return
            if path == "/api/macro":
                self._send_json(_read_json(META / "macro_latest.json", {"items": []}))
                return
            if path == "/api/nt_etf":
                self._send_json(_read_json(META / "nt_etf_matrix.json", {"items": []}))
                return
            if path == "/api/tepper":
                self._send_json(_read_json(META / "tepper_13f_latest.json", {}))
                return
            if path == "/api/smart_holders":
                self._send_json(_read_json(META / "smart_holders_latest.json", {}))
                return
            if path == "/api/erp":
                self._send_json(_read_json(META / "hs300_erp_latest.json", {}))
                return
            if path == "/api/long_cycle":
                self._send_json(_read_json(META / "long_cycle_latest.json", {}))
                return
            if path == "/api/market_breadth":
                self._send_json(_get_market_breadth())
                return
            if path == "/api/repo_rates":
                self._send_json(_read_json(META / "repo_rates_latest.json", {}))
                return
            if path == "/api/cninfo":
                self._send_json(_read_json(META / "cninfo_latest.json", {}))
                return
            if path == "/api/hithink":
                spec = _read_json(META / "ashare_special_latest.json", {})
                self._send_json({
                    "ok": True,
                    "status": _load_hithink_status(),
                    "calibration": {
                        "limit_pools": (spec.get("limit_pools") or {}).get("calibration"),
                        "lhb": (spec.get("lhb") or {}).get("calibration"),
                        "hot_stocks": (spec.get("hot_stocks") or {}).get("calibration"),
                        "valuation": spec.get("valuation_calibration"),
                        "auction": spec.get("auction_calibration"),
                        "ipo": spec.get("ipo_calibration"),
                    },
                })
                return
            if path == "/api/ashare_special":
                self._send_json(_read_json(META / "ashare_special_latest.json", {"ok": False}))
                return
            if path == "/api/sources":
                self._send_json(_read_json(META / "source_calibration_latest.json", {"ok": False, "domains": []}))
                return
            if path == "/api/health":
                self._send_json(_load_health())
                return
            if path == "/api/feishu/status":
                doc = _read_json(STRATEGIES_FILE, {})
                self._send_json(doc.get("feishu_push", {"enabled": False, "status": "paused_placeholder"}))
                return
            if path == "/api/ai/usage":
                self._send_json(analyzer.get_usage())
                return
            if path == "/api/dingpan/live":
                force_live = (qs.get("force", ["0"])[0] == "1")
                self._send_json(_load_dingpan_live(force=force_live))
                return
            if path == "/api/dingpan/intraday":
                sym = (qs.get("symbol") or [""])[0]
                mkt = (qs.get("market") or ["CN"])[0]
                force_q = (qs.get("force", ["0"])[0] == "1")
                if not sym:
                    self._send_json({"error": "symbol required"}, 400)
                    return
                self._send_json(_load_dingpan_intraday(mkt, sym, force=force_q))
                return
            if path == "/api/dingpan/playbook":
                self._send_json({
                    "ok": True,
                    "playbook": _read_json(PLAYBOOK_FILE, {}),
                    "config": analyzer.get_dingpan_config(),
                    "usage": analyzer.get_dingpan_usage(),
                })
                return
            self._send_json({"error": "not found"}, 404)
        except Exception as e:
            self._send_json({"error": str(e)}, 500)

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        body = self._read_body_json()
        try:
            if path == "/api/watchlist":
                sym_raw = str(body.get("symbol") or "").strip()
                if not sym_raw:
                    self._send_json({"error": "请输入股票代码或名称"}, 400)
                    return
                resolved_name = ""
                if any("\u4e00" <= ch <= "\u9fff" for ch in sym_raw):
                    try:
                        q_url = "https://smartbox.gtimg.cn/s3/?v=2&q=" + urllib.parse.quote(sym_raw) + "&t=all"
                        with urllib.request.urlopen(urllib.request.Request(q_url, headers={"User-Agent": "Mozilla/5.0"}), timeout=2.5) as resp:
                            hint = resp.read().decode("utf-8", errors="ignore")
                        if '="' in hint:
                            cands = hint.split('="', 1)[1].split('"', 1)[0].split("^")
                            for c in cands:
                                ps = c.split("~")
                                if len(ps) >= 5 and ps[0] in ("sh", "sz", "bj", "hk") and ps[4].startswith("GP"):
                                    sym_raw = ps[1]
                                    body["market"] = "HK" if ps[0] == "hk" else "CN"
                                    resolved_name = ps[2].encode("utf-8").decode("unicode_escape", errors="ignore")
                                    break
                    except Exception:
                        pass
                mkt, sym = _normalize_symbol(sym_raw, str(body.get("market") or ""))
                name = str(body.get("name") or resolved_name or sym).strip()[:40]
                note = str(body.get("note") or "").strip()[:120]
                doc = _read_json(WATCHLIST_FILE, {"items": []})
                items = doc.get("items") or []
                if any(i.get("market") == mkt and i.get("symbol") == sym for i in items):
                    self._send_json({"ok": True, "msg": "已存在", "items": _enrich_watchlist(items)})
                    return
                items.append({"market": mkt, "symbol": sym, "name": name, "note": note, "dingpan": False})
                doc = {"updated_at": _now_iso(), "items": items}
                _write_json(WATCHLIST_FILE, doc)
                # Build 1/2/3-hop supply-chain & policy keyword graph in background (1 LLM call, cached)
                threading.Thread(
                    target=analyzer.ensure_watchlist_graph,
                    args=(mkt, sym, name),
                    daemon=True,
                ).start()
                self._send_json({"ok": True, "items": _enrich_watchlist(items), "graph_queued": True})
                return

            if path == "/api/strategies":
                doc = _read_json(STRATEGIES_FILE, {"strategies": [], "feishu_push": {"enabled": False, "status": "paused_placeholder"}})
                strategies = doc.get("strategies") or []
                action = body.get("action")
                if action == "toggle":
                    sid = body.get("id")
                    for s in strategies:
                        if s.get("id") == sid:
                            s["enabled"] = bool(body.get("enabled", not s.get("enabled")))
                elif action == "add":
                    name = str(body.get("name") or "").strip()[:40]
                    if not name:
                        self._send_json({"error": "策略名称不能为空"}, 400)
                        return
                    sid = f"custom_{int(datetime.now().timestamp())}"
                    strategies.append({
                        "id": sid,
                        "name": name,
                        "category": str(body.get("category") or "自定义")[:20],
                        "enabled": True,
                        "priority": str(body.get("priority") or "P2"),
                        "frequency": str(body.get("frequency") or "待定"),
                        "push_feishu": False,
                        "description": str(body.get("description") or "自定义策略占位，内容待完善")[:300],
                        "data_source": str(body.get("data_source") or "待配置")[:120],
                    })
                elif action == "delete":
                    sid = body.get("id")
                    strategies = [s for s in strategies if s.get("id") != sid]
                doc["strategies"] = strategies
                doc["updated_at"] = _now_iso()
                _write_json(STRATEGIES_FILE, doc)
                self._send_json({"ok": True, **doc})
                return

            if path == "/api/ai/analyze":
                mode = str(body.get("mode") or "symbol")
                force = bool(body.get("force", True))
                if mode == "cards":
                    res = analyzer.refresh_home_cards(force=force)
                    self._send_json({"ok": True, **res})
                    return
                if mode == "hotspots":
                    res = analyzer.refresh_hot_topic_analysis(force=force)
                    self._send_json({"ok": True, **res})
                    return
                sym_raw = str(body.get("symbol") or "").strip()
                if not sym_raw:
                    self._send_json({"error": "symbol required"}, 400)
                    return
                mkt, sym = _normalize_symbol(sym_raw, str(body.get("market") or ""))
                name = str(body.get("name") or sym)
                res = analyzer.analyze_symbol(mkt, sym, name=name, force=force)
                self._send_json(res, 200 if res.get("ok") else 400)
                return

            if path == "/api/ai/ask":
                question = str(body.get("question") or "").strip()
                history = body.get("history") if isinstance(body.get("history"), list) else []
                try:
                    res = analyzer.ask_research_assistant(question, history=history)
                    self._send_json(res, 200 if res.get("ok") else 400)
                except Exception as e:
                    self._send_json({"ok": False, "error": str(e)}, 400)
                return

            if path == "/api/control/pause":
                want = bool(body.get("paused", not PAUSE_ALL_FLAG.exists()))
                PAUSE_ALL_FLAG.parent.mkdir(parents=True, exist_ok=True)
                if want:
                    PAUSE_ALL_FLAG.write_text(_now_iso() + "\n", encoding="utf-8")
                else:
                    PAUSE_ALL_FLAG.unlink(missing_ok=True)
                self._send_json({"ok": True, "paused_all": PAUSE_ALL_FLAG.exists()})
                return

            if path == "/api/stock/note":
                sym_raw = str(body.get("symbol") or "").strip()
                mkt, sym = _normalize_symbol(sym_raw, str(body.get("market") or ""))
                note = str(body.get("note") or "").strip()[:300]
                notes_doc = _read_json(STOCK_NOTES_FILE, {})
                notes_doc[f"{mkt}:{sym}"] = note
                _write_json(STOCK_NOTES_FILE, notes_doc)
                self._send_json({"ok": True, "market": mkt, "symbol": sym, "note": note})
                return

            if path == "/api/watchlist/position":
                sym_raw = str(body.get("symbol") or "").strip()
                if not sym_raw:
                    self._send_json({"error": "symbol required"}, 400)
                    return
                mkt, sym = _normalize_symbol(sym_raw, str(body.get("market") or ""))
                key = f"{mkt}:{sym}"
                positions_doc = _read_json(POSITIONS_FILE, {})

                if body.get("action") == "clear":
                    positions_doc.pop(key, None)
                    _write_json(POSITIONS_FILE, positions_doc)
                    self._send_json({"ok": True, "market": mkt, "symbol": sym, "position": None})
                    return

                mode = "lots" if body.get("mode") == "lots" else "direct"
                if mode == "lots":
                    clean_lots = _clean_pos_lots(body.get("lots") or [])
                    if not clean_lots:
                        self._send_json({"error": "请至少录入一笔有效的买入价格和股数"}, 400)
                        return
                    total_shares = sum(x["shares"] for x in clean_lots)
                    total_cost = sum(x["price"] * x["shares"] for x in clean_lots)
                    if total_shares <= 0 or total_cost <= 0:
                        self._send_json({"error": "请至少录入一笔有效的买入价格和股数"}, 400)
                        return
                    avg_cost = total_cost / total_shares
                else:
                    cp = _safe_pos_float(body.get("cost_price"))
                    sh = _safe_pos_float(body.get("shares"))
                    if cp is None or sh is None or cp <= 0 or sh <= 0:
                        self._send_json({"error": "请输入大于 0 的成本价和股数"}, 400)
                        return
                    avg_cost = cp
                    total_shares = sh
                    prev_entry = positions_doc.get(key) if isinstance(positions_doc.get(key), dict) else {}
                    clean_lots = _clean_pos_lots(body.get("lots") if isinstance(body.get("lots"), list) else (prev_entry.get("lots") or []))

                entry = {
                    "mode": mode,
                    "cost_price": round(avg_cost, 4),
                    "shares": round(total_shares, 4),
                    "lots": clean_lots,
                    "updated_at": _now_iso(),
                }
                positions_doc[key] = entry
                _write_json(POSITIONS_FILE, positions_doc)

                latest_close = None
                if DB.exists():
                    con = _ro_con()
                    try:
                        row = con.execute(
                            "SELECT close FROM bars_daily WHERE market=? AND symbol=? AND close IS NOT NULL ORDER BY date DESC LIMIT 1",
                            (mkt, sym),
                        ).fetchone()
                        if row and row[0] is not None:
                            latest_close = float(row[0])
                    except Exception:
                        latest_close = None
                    finally:
                        con.close()
                computed = _compute_position(entry, latest_close, mkt)
                self._send_json({"ok": True, "market": mkt, "symbol": sym, "position": computed})
                return

            if path == "/api/stock/kaixin_review":
                sym_raw = str(body.get("symbol") or "").strip()
                mkt, sym = _normalize_symbol(sym_raw, str(body.get("market") or ""))
                day = str(body.get("date") or "").strip()
                note = str(body.get("user_note") or "").strip()[:300]
                rpath = META / "kaixin_reviews" / f"{mkt}_{sym}.json"
                doc = _read_json(rpath, {})
                for d in (doc.get("days") or []):
                    if d.get("date") == day:
                        d["user_note"] = note
                        break
                _write_json(rpath, doc)
                self._send_json({"ok": True, "date": day, "user_note": note})
                return

            if path == "/api/watchlist/dingpan":
                sym_raw = str(body.get("symbol") or "").strip()
                if not sym_raw:
                    self._send_json({"error": "symbol required"}, 400)
                    return
                mkt, sym = _normalize_symbol(sym_raw, str(body.get("market") or ""))
                doc = _read_json(WATCHLIST_FILE, {"items": []})
                items = doc.get("items") or []
                found = False
                new_val = False
                for it in items:
                    if str(it.get("market") or "CN").upper() == mkt and str(it.get("symbol") or "").upper() == sym:
                        if "dingpan" in body:
                            new_val = bool(body.get("dingpan"))
                        else:
                            new_val = not bool(it.get("dingpan", False))
                        it["dingpan"] = new_val
                        found = True
                        break
                if not found:
                    self._send_json({"error": f"自选股中未找到 {mkt}:{sym}"}, 404)
                    return
                doc = {"updated_at": _now_iso(), "items": items}
                _write_json(WATCHLIST_FILE, doc)
                if premarket_playbook is not None:
                    try:
                        premarket_playbook.generate_playbook(use_ai=False)
                    except Exception:
                        pass
                dp_cnt = sum(1 for it in items if it.get("dingpan"))
                _DINGPAN_LIVE_CACHE["ts"] = 0.0
                self._send_json({"ok": True, "market": mkt, "symbol": sym, "dingpan": new_val, "dingpan_count": dp_cnt})
                return

            if path == "/api/dingpan/playbook":
                with_ai = bool(body.get("with_ai", False))
                if premarket_playbook is None:
                    self._send_json({"ok": False, "error": "盘前剧本模块未就绪"}, 500)
                    return
                pb = premarket_playbook.generate_playbook(use_ai=with_ai)
                _DINGPAN_LIVE_CACHE["ts"] = 0.0
                self._send_json({"ok": True, "playbook": pb, "usage": analyzer.get_dingpan_usage()})
                return

            if path == "/api/dingpan/config":
                cfg = analyzer.save_dingpan_config(body if isinstance(body, dict) else {})
                self._send_json({"ok": True, "config": cfg, "usage": analyzer.get_dingpan_usage()})
                return

            self._send_json({"error": "not found"}, 404)
        except Exception as e:
            self._send_json({"error": str(e)}, 500)

    def do_DELETE(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path != "/api/watchlist":
            self._send_json({"error": "not found"}, 404)
            return
        qs = urllib.parse.parse_qs(parsed.query)
        mkt = (qs.get("market") or [""])[0].upper()
        sym = (qs.get("symbol") or [""])[0].upper()
        doc = _read_json(WATCHLIST_FILE, {"items": []})
        items = [i for i in (doc.get("items") or []) if not (i.get("market") == mkt and i.get("symbol") == sym)]
        doc = {"updated_at": _now_iso(), "items": items}
        _write_json(WATCHLIST_FILE, doc)
        analyzer.remove_watchlist_graph(mkt, sym)
        self._send_json({"ok": True, "items": _enrich_watchlist(items)})


def main() -> None:
    host = os.environ.get("DASH_HOST", "0.0.0.0")
    port = int(os.environ.get("DASH_PORT", "8088"))
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"Stock Dashboard running at http://{host}:{port} (ROOT={ROOT})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
