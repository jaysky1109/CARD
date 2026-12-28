#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Technical indicators + quota-guarded DeepSeek (deepseek-flash) conclusion engine.

Design principles:
  1. Math in Python, conclusions in LLM (zero hallucination, minimal tokens).
  2. Strict daily call budget (DEEPSEEK_DAILY_LIMIT, default 30/day) in meta/ai_usage.json.
  3. Change-gate: skip LLM call if price moved <0.8% and no force flag (saves cost).
  4. Caches written to meta/ai_cards.json (home cards) and meta/ai_details/{market}_{symbol}.json.
  5. Enforces a-share-discipline: weak market downgrades, confidence=C forbids position verbs,
     equity-bond overlap != bottom confirmed.
"""
from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
DB = ROOT / "db" / "market.sqlite"
META = ROOT / "meta"
SECRETS = ROOT / ".secrets" / "env"

USAGE_FILE = META / "ai_usage.json"
DINGPAN_CONFIG_FILE = META / "dingpan_config.json"
DINGPAN_USAGE_FILE = META / "dingpan_ai_usage.json"
CARDS_FILE = META / "ai_cards.json"
DETAILS_DIR = META / "ai_details"
WATCHLIST_FILE = META / "dashboard_watchlist.json"
WATCHLIST_GRAPH_FILE = META / "watchlist_graph.json"
HOT_TRACKER_FILE = META / "hot_topics_tracker.json"
HOT_ANALYSIS_FILE = META / "hot_topics_analysis.json"

DEFAULT_DINGPAN_CONFIG = {
    "ai_daily_limit": 60,
    "poll_interval_sec": 45,
    "cooldown_min": 12,
    "push_dashboard": True,
    "push_feishu": True,
    "trading_hours_only": True,
    "crash_drop_pct": -2.0,
    "index_divergence_down_ratio": 0.72,
}

# Subtle official-media / policy hedging & slowdown phrases that signal latent headwinds
HEDGE_WORDS = (
    "进入协商", "仍在协商", "继续磋商", "稳妥推进", "审慎评估", "优化节奏",
    "暂缓", "放缓", "停滞", "停摆", "推迟", "延期", "不确定性", "承压",
    "再平衡", "阶段性调整", "分阶段", "有待观察", "重新评估", "收紧",
    "限制", "受限", "取消", "中断", "受阻", "摩擦", "审查", "否决",
)


def _now() -> datetime:
    return datetime.now(CST)


def _load_env() -> None:
    if not SECRETS.exists():
        return
    for line in SECRETS.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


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


def get_usage() -> dict:
    _load_env()
    limit = int(os.environ.get("DEEPSEEK_DAILY_LIMIT", "15"))
    today = _now().strftime("%Y-%m-%d")
    u = _read_json(USAGE_FILE, {})
    if u.get("date") != today:
        u = {"date": today, "calls": 0, "limit": limit, "tokens_in": 0, "tokens_out": 0, "history": []}
    u["limit"] = limit
    u["remaining"] = max(0, limit - int(u.get("calls") or 0))
    return u


def _record_usage(tag: str, model: str, tin: int, tout: int) -> dict:
    u = get_usage()
    u["calls"] = int(u.get("calls") or 0) + 1
    u["tokens_in"] = int(u.get("tokens_in") or 0) + int(tin or 0)
    u["tokens_out"] = int(u.get("tokens_out") or 0) + int(tout or 0)
    u["remaining"] = max(0, u["limit"] - u["calls"])
    u["updated_at"] = _now().isoformat(timespec="seconds")
    hist = u.get("history") or []
    hist.append({"at": _now().strftime("%H:%M:%S"), "tag": tag, "model": model, "in": tin, "out": tout})
    u["history"] = hist[-40:]
    _write_json(USAGE_FILE, u)
    return u


def get_dingpan_config() -> dict:
    cfg = dict(DEFAULT_DINGPAN_CONFIG)
    raw = _read_json(DINGPAN_CONFIG_FILE, {})
    if isinstance(raw, dict):
        for k in DEFAULT_DINGPAN_CONFIG:
            if k in raw and raw[k] is not None:
                cfg[k] = raw[k]
    return cfg


def save_dingpan_config(patch: dict) -> dict:
    cfg = get_dingpan_config()
    if isinstance(patch, dict):
        if "ai_daily_limit" in patch:
            try:
                cfg["ai_daily_limit"] = max(5, min(200, int(patch["ai_daily_limit"])))
            except Exception:
                pass
        if "poll_interval_sec" in patch:
            try:
                cfg["poll_interval_sec"] = max(30, min(120, int(patch["poll_interval_sec"])))
            except Exception:
                pass
        if "cooldown_min" in patch:
            try:
                cfg["cooldown_min"] = max(3, min(60, int(patch["cooldown_min"])))
            except Exception:
                pass
        for bk in ("push_dashboard", "push_feishu", "trading_hours_only"):
            if bk in patch:
                cfg[bk] = bool(patch[bk])
        if "crash_drop_pct" in patch:
            try:
                cfg["crash_drop_pct"] = max(-8.0, min(-0.5, round(float(patch["crash_drop_pct"]), 2)))
            except Exception:
                pass
        if "index_divergence_down_ratio" in patch:
            try:
                cfg["index_divergence_down_ratio"] = max(0.55, min(0.95, round(float(patch["index_divergence_down_ratio"]), 2)))
            except Exception:
                pass
    cfg["updated_at"] = _now().isoformat(timespec="seconds")
    _write_json(DINGPAN_CONFIG_FILE, cfg)
    return cfg


def get_dingpan_usage() -> dict:
    cfg = get_dingpan_config()
    limit = int(cfg.get("ai_daily_limit") or 60)
    today = _now().strftime("%Y-%m-%d")
    u = _read_json(DINGPAN_USAGE_FILE, {})
    if u.get("date") != today:
        u = {"date": today, "calls": 0, "limit": limit, "tokens_in": 0, "tokens_out": 0, "history": []}
    u["limit"] = limit
    u["remaining"] = max(0, limit - int(u.get("calls") or 0))
    return u


def _record_dingpan_usage(tag: str, model: str, tin: int, tout: int) -> dict:
    u = get_dingpan_usage()
    u["calls"] = int(u.get("calls") or 0) + 1
    u["tokens_in"] = int(u.get("tokens_in") or 0) + int(tin or 0)
    u["tokens_out"] = int(u.get("tokens_out") or 0) + int(tout or 0)
    u["remaining"] = max(0, u["limit"] - u["calls"])
    u["updated_at"] = _now().isoformat(timespec="seconds")
    hist = u.get("history") or []
    hist.append({"at": _now().strftime("%H:%M:%S"), "tag": tag, "model": model, "in": tin, "out": tout})
    u["history"] = hist[-80:]
    _write_json(DINGPAN_USAGE_FILE, u)
    return u


def _ema(vals: list[float], period: int) -> list[float]:
    if not vals:
        return []
    k = 2.0 / (period + 1)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def compute_indicators(bars: list[dict]) -> dict:
    """Compute MA5/10/20/60, support/resistance, MACD(12,26,9), RSI(14), BOLL(20,2), volume ratio, amplitude."""
    if not bars:
        return {}
    closes = [float(b["close"]) for b in bars if b.get("close") is not None]
    highs = [float(b["high"]) if b.get("high") is not None else float(b["close"]) for b in bars if b.get("close") is not None]
    lows = [float(b["low"]) if b.get("low") is not None else float(b["close"]) for b in bars if b.get("close") is not None]
    vols = [float(b["volume"]) if b.get("volume") is not None else 0.0 for b in bars if b.get("close") is not None]
    if not closes:
        return {}

    n = len(closes)
    last_c = closes[-1]
    prev_c = closes[-2] if n >= 2 else last_c
    pct = round((last_c - prev_c) / prev_c * 100, 2) if prev_c else 0.0

    def ma(p: int) -> float | None:
        return round(sum(closes[-p:]) / p, 3) if n >= p else None

    ma5, ma10, ma20, ma60 = ma(5), ma(10), ma(20), ma(60)

    # Support / Resistance (20d & 60d swing highs/lows + classic pivot from last bar)
    h20, l20 = max(highs[-20:]), min(lows[-20:])
    h60, l60 = max(highs[-60:]), min(lows[-60:])
    pivot = (highs[-1] + lows[-1] + closes[-1]) / 3.0
    r1 = 2 * pivot - lows[-1]
    s1 = 2 * pivot - highs[-1]
    resistance = sorted({round(x, 2) for x in [r1, h20, h60] if x >= last_c * 0.995})
    support = sorted({round(x, 2) for x in [s1, l20, l60] if x <= last_c * 1.005}, reverse=True)
    primary_res = resistance[0] if resistance else round(h20, 2)
    primary_sup = support[0] if support else round(l20, 2)

    # RSI(14)
    rsi14 = None
    if n >= 15:
        gains, losses = [], []
        for i in range(-14, 0):
            diff = closes[i] - closes[i - 1]
            gains.append(max(diff, 0.0))
            losses.append(max(-diff, 0.0))
        ag, al = sum(gains) / 14.0, sum(losses) / 14.0
        rsi14 = round(100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al), 1)

    # MACD(12,26,9)
    macd_dif = macd_dea = macd_hist = None
    if n >= 26:
        e12 = _ema(closes, 12)
        e26 = _ema(closes, 26)
        dif = [a - b for a, b in zip(e12, e26)]
        dea = _ema(dif, 9)
        macd_dif = round(dif[-1], 3)
        macd_dea = round(dea[-1], 3)
        macd_hist = round((dif[-1] - dea[-1]) * 2, 3)

    # BOLL(20, 2)
    boll_mid = boll_up = boll_dn = None
    if n >= 20:
        w = closes[-20:]
        mean = sum(w) / 20.0
        std = math.sqrt(sum((x - mean) ** 2 for x in w) / 20.0)
        boll_mid = round(mean, 2)
        boll_up = round(mean + 2 * std, 2)
        boll_dn = round(mean - 2 * std, 2)

    # Amplitude & Volume ratio
    amp = round((highs[-1] - lows[-1]) / prev_c * 100, 2) if prev_c else 0.0
    vol_ratio = None
    if n >= 6:
        avg5 = sum(vols[-6:-1]) / 5.0
        if avg5 > 0:
            vol_ratio = round(vols[-1] / avg5, 2)

    # Trend regime proxy (for discipline switches)
    high_vol_warn = bool(amp > 4.0 or (vol_ratio is not None and vol_ratio > 1.5))
    ma_align = "多头排列" if (ma5 and ma10 and ma20 and ma5 > ma10 > ma20) else (
        "空头排列" if (ma5 and ma10 and ma20 and ma5 < ma10 < ma20) else "震荡交织"
    )
    return {
        "latest_date": bars[-1]["date"],
        "latest_close": round(last_c, 3),
        "pct_chg": pct,
        "ma5": ma5,
        "ma10": ma10,
        "ma20": ma20,
        "ma60": ma60,
        "ma_align": ma_align,
        "support": round(primary_sup, 2),
        "support_20d": round(l20, 2),
        "support_60d": round(l60, 2),
        "resistance": round(primary_res, 2),
        "resistance_20d": round(h20, 2),
        "resistance_60d": round(h60, 2),
        "rsi14": rsi14,
        "macd_dif": macd_dif,
        "macd_dea": macd_dea,
        "macd_hist": macd_hist,
        "boll_up": boll_up,
        "boll_mid": boll_mid,
        "boll_dn": boll_dn,
        "amplitude_pct": amp,
        "vol_ratio_5d": vol_ratio,
        "high_vol_warn": high_vol_warn,
    }


def _resolve_single_llm() -> tuple[str, str, list[str]]:
    """统一单模型配置解析：优先通用 LLM_*，其次单模型 GEMINI_API_KEY，最后向后兼容 DEEPSEEK_API_KEY。"""
    _load_env()
    llm_key = (os.environ.get("LLM_API_KEY") or "").strip()
    llm_base = (os.environ.get("LLM_BASE_URL") or "").strip().rstrip("/")
    llm_model = (os.environ.get("LLM_MODEL") or "").strip()
    if llm_key or (llm_base and ("127.0.0.1" in llm_base or "localhost" in llm_base)):
        return llm_key, (llm_base or "https://api.openai.com/v1"), [llm_model or "gpt-4o-mini"]

    gem_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if gem_key:
        m_main = (os.environ.get("GEMINI_MODEL") or os.environ.get("GEMINI_MODEL_DEEP") or "gemini-3.5-flash").strip()
        m_fast = (os.environ.get("GEMINI_MODEL_FAST") or "gemini-3.5-flash-lite").strip()
        chain = []
        for m in (m_main, m_fast, "gemini-flash-latest"):
            if m and m not in chain:
                chain.append(m)
        return gem_key, "https://generativelanguage.googleapis.com/v1beta/openai", chain

    ds_key = (os.environ.get("DEEPSEEK_API_KEY") or "").strip()
    if ds_key:
        ds_base = (os.environ.get("DEEPSEEK_BASE_URL") or "https://api.deepseek.com/v1").rstrip("/")
        ds_model = (os.environ.get("DEEPSEEK_MODEL") or "deepseek-chat").strip()
        return ds_key, ds_base, [ds_model]

    raise RuntimeError("未配置 AI 模型密钥（请在 .env 中配置 LLM_API_KEY 或 GEMINI_API_KEY）")


def _invoke_llm_json(system_prompt: str, user_prompt: str, max_tokens: int, timeout: int = 45) -> tuple[dict, str, dict]:
    key, base, models = _resolve_single_llm()
    last_err: Exception = RuntimeError("no model")
    for model in models:
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.2,
            "max_tokens": max_tokens,
            "response_format": {"type": "json_object"},
        }
        headers = {"Content-Type": "application/json"}
        if key:
            headers["Authorization"] = f"Bearer {key}"
        req = Request(
            f"{base}/chat/completions",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urlopen(req, timeout=timeout) as r:
                data = json.loads(r.read().decode("utf-8", "replace"))
            u = data.get("usage") or {}
            content = (((data.get("choices") or [{}])[0].get("message") or {}).get("content") or "{}").strip()
            if content.startswith("```"):
                content = content.split("\n", 1)[-1].rsplit("```", 1)[0].strip()
            return json.loads(content), model, u
        except Exception as e:
            last_err = e
    raise last_err


def _call_deepseek(system_prompt: str, user_prompt: str, tag: str, max_tokens: int = 450) -> dict:
    usage = get_usage()
    if usage["remaining"] <= 0:
        raise RuntimeError(f"QUOTA_EXCEEDED: {usage['calls']}/{usage['limit']}")
    res, model, u = _invoke_llm_json(system_prompt, user_prompt, max_tokens=max_tokens, timeout=45)
    _record_usage(tag, model, int(u.get("prompt_tokens") or 0), int(u.get("completion_tokens") or 0))
    return res


def call_deepseek_dingpan(system_prompt: str, user_prompt: str, tag: str, max_tokens: int = 500) -> dict:
    """Dedicated single-LLM caller backed by the independent Dingpan quota pool (default 60/day)."""
    usage = get_dingpan_usage()
    if usage["remaining"] <= 0:
        raise RuntimeError(f"DINGPAN_QUOTA_EXCEEDED: {usage['calls']}/{usage['limit']}")
    res, model, u = _invoke_llm_json(system_prompt, user_prompt, max_tokens=max_tokens, timeout=45)
    _record_dingpan_usage(tag, model, int(u.get("prompt_tokens") or 0), int(u.get("completion_tokens") or 0))
    return res


def _fetch_bars(market: str, symbol: str, limit: int = 90) -> list[dict]:
    if not DB.exists():
        return []
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT date, open, high, low, close, volume, amount, source "
            "FROM bars_daily WHERE market=? AND symbol=? ORDER BY date DESC LIMIT ?",
            (market, symbol, limit),
        ).fetchall()
        return [
            {
                "date": r[0], "open": r[1], "high": r[2], "low": r[3],
                "close": r[4], "volume": r[5], "amount": r[6], "source": r[7],
            }
            for r in reversed(rows)
        ]
    finally:
        con.close()


def _recent_policy_news(limit: int = 6) -> list[str]:
    if not DB.exists():
        return []
    skip = ("每日市场要闻回顾", "早报", "晚报", "午报", "哥伦比亚")
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT title FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - 800 FROM news), 0) "
            "AND (title LIKE '%政策%' OR title LIKE '%民生%' OR title LIKE '%宏观%' OR source LIKE '%联播%') "
            "ORDER BY published_at DESC LIMIT 20"
        ).fetchall()
        out = []
        for (title,) in rows:
            t = re.sub(r"^\[[^\]]+\]\s*", "", (title or "").strip())
            if not t or any(s in t for s in skip):
                continue
            out.append(t[:55])
            if len(out) >= limit:
                break
        return out
    finally:
        con.close()


def _recent_core_news(limit: int = 8) -> list[dict]:
    if not DB.exists():
        return []
    kws = (
        "LPR", "降息", "降准", "美联储", "加息", "关税", "制裁", "法案",
        "芯片", "半导体", "国务院", "央行", "财政", "发改委", "证监会", "汇率", "联播", "美方", "中方",
    )
    skip = ("每日市场要闻回顾", "早报", "晚报", "午报", "哥伦比亚")
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT published_at, title FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - 2000 FROM news), 0) "
            "ORDER BY id DESC LIMIT 400"
        ).fetchall()
        picked = []
        seen = set()
        for pub, title in rows:
            t = re.sub(r"^\[[^\]]+\]\s*", "", (title or "").strip())
            if not t or t in seen or ("：" in t[:16] and "公告" in t) or any(s in t for s in skip):
                continue
            if any(k in t for k in kws):
                seen.add(t)
                picked.append({"at": (pub or "")[:16], "title": t[:90]})
                if len(picked) >= limit:
                    break
        return picked
    finally:
        con.close()


def _slim_ind(ind: dict) -> dict:
    keep = ("latest_date", "latest_close", "pct_chg", "ma_align", "ma5", "ma20", "support", "resistance", "rsi14", "macd_hist", "vol_ratio_5d", "high_vol_warn")
    return {k: ind.get(k) for k in keep if k in ind}


def _futures_brief() -> str:
    doc = _read_json(META / "futures_latest.json", {})
    items = doc.get("items") or []
    pick = [x for x in items if x.get("symbol") in ("A50", "NQ", "BRENT", "XAU", "LME_CU", "LC0", "NG")]
    return "；".join(f"{x['name']} {x['price']}({x.get('pct_chg')}%)" for x in pick) or "暂无"


def _overlap_brief() -> str:
    md = META / "equity_bond_overlap_alerts.md"
    if not md.exists():
        return "未取到"
    for line in md.read_text(encoding="utf-8", errors="replace").splitlines():
        if "当前告警" in line:
            return line.strip()
    return "未取到"


def _market_regime_check() -> dict:
    """Simple 60d direction concentration check (L1 degeneration switch)."""
    bars = _fetch_bars("CN_INDEX", "000300", 70)
    if len(bars) < 20:
        return {"regime": "未知", "up_ratio": None, "degraded": False}
    ups = sum(1 for i in range(1, len(bars)) if (bars[i]["close"] or 0) >= (bars[i - 1]["close"] or 0))
    ratio = ups / (len(bars) - 1)
    # Check 60d ma20 slope proxy
    closes = [float(b["close"]) for b in bars if b.get("close")]
    ma20 = sum(closes[-20:]) / 20.0
    ma20_prev = sum(closes[-40:-20]) / 20.0 if len(closes) >= 40 else ma20
    regime = "震荡偏多" if closes[-1] > ma20 and ma20 >= ma20_prev else (
        "震荡偏空" if closes[-1] < ma20 and ma20 <= ma20_prev else "震荡轮动"
    )
    return {"regime": regime, "up_ratio_60d": round(ratio * 100, 1), "degraded": ratio >= 0.8 or ratio <= 0.2}


SYS_PROMPT = (
    "你是严谨的A股投研助手，输出必须克制、客观、通俗易懂的简体中文。\n"
    "硬规则：\n"
    "1. 只依据给出的量化指标与新闻摘要，严禁编造数据、内幕或席位胜率。\n"
    "2. 弱市/震荡偏空或高波动（high_vol_warn=true）时，建议必须降级为观望/控制仓位，并写明原因。\n"
    "3. 股债重合仅作时间点告警，严禁写成「已止跌/底部确认」。\n"
    "4. 300ETF占比仅作代理信号，严禁写成「国家队实锤买入」。\n"
    "5. confidence=C 时不得使用加仓/满仓/抄底等仓位动词。\n"
    "6. 投研视角：区分「预期差」与消息本身；提示当前更偏「杀估值(PE)」还是「杀业绩(EPS)/二阶导放缓」，按行业选对标尺(PB/PS/PCF/PEG)；坚持「高概率优先+赔率思维」。\n"
    "7. 若给出关联新闻且含官媒隐晦降温词(如进入协商/稳妥推进/审慎评估/放缓/不确定性)，须识别为潜在隐性利空，严禁误判为利好。\n"
    "8. 必须严格输出合法 JSON 对象，字段：summary(20-45字一句话摘要), advice(15-40字可执行建议), "
    "confidence(A/B/C), risk_level(low/mid/high), detail(120-260字详细分析，含技术面、估值标尺与环境约束), "
    "falsification(15-40字证伪/观察条件)。"
)


def _load_wl_graph() -> dict:
    doc = _read_json(WATCHLIST_GRAPH_FILE, {})
    return doc if isinstance(doc, dict) else {}


def ensure_watchlist_graph(market: str, symbol: str, name: str = "", force: bool = False) -> dict:
    """Build & cache a 6-dimension research graph for any stock (company, sector, L1/L2 supply chain, competition/share, substitution, policy)."""
    key = f"{market.upper()}:{symbol.upper()}"
    g = _load_wl_graph()
    if not force and key in g and g[key].get("dims"):
        return g[key]
    sys_g = (
        "你是严谨的A股/科技产业研究总监。请为指定公司生成「6维消息面关联图谱」，适用于传统制造也适用于硬科技(如机器人/半导体/AI)。\n"
        "必须输出严格合法 JSON：\n"
        '{"business":"15-40字主营与产业链定位",'
        '"valuation_ruler":"适用估值标尺(如PB/PS/PCF/PEG/PE)及原因",'
        '"dims":{'
        '"company":["3-6个公司本体关键词：简称/核心产品/招牌型号"],'
        '"sector":["4-6个所属板块与关联行业词"],'
        '"up_down_l1":{"keywords":["4-7个一级上下游关键词"],"companies":["2-5家直接上下游代表公司"],"policy":["2-4个直接行业政策词"]},'
        '"up_down_l2":{"keywords":["4-7个二级上下游(上下游的上下游)关键词"],"companies":["2-4家二级代表公司/巨头"],"policy":["2-4个上游资源/下游终端政策词"]},'
        '"competition":{"rivals":["3-5家垂类直接竞争对手"],"peer_list":[{"symbol":"6位A股代码","name":"简称","role":"直接竞对/下游龙头/同业对照"}],"keywords":["份额","市占率","中标","出货量","价格战","降价","跃进","缩量"],"note":"15-40字当前竞争焦点与相互影响"},'
        '"substitution":{"threats":["2-4条可能取代本公司的技术/产品路线"],"enablers":["2-4条本公司正在取代的旧路线"],"keywords":["替代","取代","技术路线","自研","淘汰","迭代"],"note":"15-35字核心替代风险或机会"},'
        '"policy":["4-7个宏观/区域/监管政策关键词"]'
        '},'
        '"risk_signals":["3-5条隐晦降温或结构性风险情景(含官媒委婉表达、对手抢份额、路线被替代)"]}\n'
        "短词为主(2-8字)，严谨克制，严禁编造未核实的客户或合同。"
    )
    user_g = json.dumps({"market": market, "symbol": symbol, "name": name or symbol}, ensure_ascii=False)
    try:
        res = _call_deepseek(sys_g, user_g, tag=f"wl_graph_6d:{symbol}", max_tokens=900)
    except Exception as e:
        return {"market": market, "symbol": symbol, "name": name or symbol, "error": str(e)}

    dims_raw = res.get("dims") or {}
    def _cl(arr, n=10):
        return [str(x).strip() for x in (arr or []) if str(x).strip()][:n]

    l1 = dims_raw.get("up_down_l1") or {}
    l2 = dims_raw.get("up_down_l2") or {}
    comp = dims_raw.get("competition") or {}
    sub = dims_raw.get("substitution") or {}

    comp_kws = _cl(comp.get("keywords"), 10)
    for base_ck in ("份额", "市占率", "出货量", "中标", "价格战"):
        if base_ck not in comp_kws:
            comp_kws.append(base_ck)

    sub_kws = _cl(sub.get("keywords"), 10)
    for base_sk in ("替代", "取代", "技术路线", "自研", "淘汰"):
        if base_sk not in sub_kws:
            sub_kws.append(base_sk)

    dims = {
        "company": _cl(dims_raw.get("company"), 8),
        "sector": _cl(dims_raw.get("sector"), 8),
        "up_down_l1": {
            "keywords": _cl(l1.get("keywords"), 8),
            "companies": _cl(l1.get("companies"), 6),
            "policy": _cl(l1.get("policy"), 5),
        },
        "up_down_l2": {
            "keywords": _cl(l2.get("keywords"), 8),
            "companies": _cl(l2.get("companies"), 6),
            "policy": _cl(l2.get("policy"), 5),
        },
        "competition": {
            "rivals": _cl(comp.get("rivals"), 6),
            "peer_list": [
                {"symbol": str(p.get("symbol") or "").strip(), "name": str(p.get("name") or "").strip(), "role": str(p.get("role") or "竞对")[:20]}
                for p in (comp.get("peer_list") or [])
                if isinstance(p, dict) and p.get("symbol")
            ][:5],
            "keywords": comp_kws[:12],
            "note": str(comp.get("note") or "")[:120],
        },
        "substitution": {
            "threats": _cl(sub.get("threats"), 5),
            "enablers": _cl(sub.get("enablers"), 5),
            "keywords": sub_kws[:12],
            "note": str(sub.get("note") or "")[:80],
        },
        "policy": _cl(dims_raw.get("policy"), 8),
    }
    for must in (name, symbol):
        if must and must not in dims["company"]:
            dims["company"].insert(0, str(must))

    entry = {
        "market": market.upper(),
        "symbol": symbol.upper(),
        "name": name or symbol,
        "schema": "6d",
        "business": res.get("business") or "",
        "valuation_ruler": res.get("valuation_ruler") or "",
        "dims": dims,
        "risk_signals": _cl(res.get("risk_signals"), 6),
        "updated_at": _now().isoformat(timespec="seconds"),
    }
    g[key] = entry
    _write_json(WATCHLIST_GRAPH_FILE, g)
    return entry


def remove_watchlist_graph(market: str, symbol: str) -> None:
    key = f"{market.upper()}:{symbol.upper()}"
    g = _load_wl_graph()
    if key in g:
        del g[key]
        _write_json(WATCHLIST_GRAPH_FILE, g)


def match_watchlist_news(wl_items: list[dict], max_per_stock: int = 5, lookback_rows: int = 2000) -> dict:
    """Zero-LLM SQL pre-filter: classify recent news into the 6 research dimensions + subtle hedging words."""
    if not wl_items or not DB.exists():
        return {}
    g = _load_wl_graph()
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT source, published_at, title, body, url FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - ? FROM news), 0) "
            "ORDER BY published_at DESC",
            (lookback_rows,),
        ).fetchall()
    finally:
        con.close()

    def _clean(arr):
        return [str(k).strip() for k in (arr or []) if k and len(str(k).strip()) >= 2]

    out = {}
    for wi in wl_items[:15]:
        mkt = str(wi.get("market") or "CN").upper()
        sym = str(wi.get("symbol") or "").upper()
        name = wi.get("name") or sym
        key = f"{mkt}:{sym}"
        ge = g.get(key) or {}
        dims = ge.get("dims") or {}

        if dims:
            l1 = dims.get("up_down_l1") or {}
            l2 = dims.get("up_down_l2") or {}
            comp = dims.get("competition") or {}
            sub = dims.get("substitution") or {}
            # Anchor words (company/sector/supply-chain/rivals) ensure generic words like "份额"/"替代" don't create cross-industry noise
            anchors = _clean(
                (dims.get("company") or [name, sym])
                + (dims.get("sector") or [])
                + (l1.get("keywords") or [])
                + (l1.get("companies") or [])
                + (comp.get("rivals") or [])
            )
            buckets = [
                (1, "company", "公司本体", _clean(dims.get("company") or [name, sym]), False),
                (2, "competition", "竞争与份额", _clean(comp.get("rivals")), False),
                (3, "up_down_l1", "一级上下游", _clean((l1.get("companies") or []) + (l1.get("keywords") or []) + (l1.get("policy") or [])), False),
                (4, "sector", "板块与行业", _clean(dims.get("sector")), False),
                (5, "substitution", "替代关系", _clean((sub.get("threats") or []) + (sub.get("enablers") or [])), False),
                (6, "up_down_l2", "二级上下游", _clean((l2.get("companies") or []) + (l2.get("keywords") or []) + (l2.get("policy") or [])), False),
                (7, "policy", "政策面", _clean(dims.get("policy")), False),
                # Generic share/substitution keywords require at least one industry/company anchor in the same article
                (2, "competition", "竞争与份额", _clean(comp.get("keywords")), True),
                (5, "substitution", "替代关系", _clean(sub.get("keywords")), True),
            ]
        else:
            anchors = _clean([name, sym])
            buckets = [(1, "company", "公司本体", _clean(ge.get("kw_l1") or [name, sym]), False)]

        hits = []
        seen_t = set()
        for src, pa, title, body, url in rows:
            t = (title or "").strip()
            if not t or t in seen_t:
                continue
            blob = f"{t} {(body or '')[:260]}"
            has_anchor = any(a in blob for a in anchors)
            matched = None
            for prio, dcode, dlabel, kws, need_anchor in buckets:
                if need_anchor and not has_anchor:
                    continue
                for kw in kws:
                    if kw in blob:
                        matched = (prio, dcode, dlabel, kw)
                        break
                if matched:
                    break
            if not matched:
                continue
            prio, dcode, dlabel, mkw = matched
            hedge_hits = [hw for hw in HEDGE_WORDS if hw in blob]
            seen_t.add(t)
            hits.append({
                "source": src or "",
                "published_at": pa or "",
                "title": t[:72],
                "url": url or "",
                "prio": prio,
                "dim": dcode,
                "dim_label": dlabel,
                "matched_kw": mkw,
                "hedge_warn": bool(hedge_hits),
                "hedge_words": hedge_hits[:3],
            })
        hits.sort(key=lambda x: (x["prio"], 0 if x["hedge_warn"] else 1, x["published_at"]), reverse=False)
        out[key] = {
            "market": mkt,
            "symbol": sym,
            "name": name,
            "business": ge.get("business") or "",
            "valuation_ruler": ge.get("valuation_ruler") or "",
            "graph_ready": bool(dims),
            "dims": dims,
            "hits": hits[:max_per_stock],
        }
    return out


def analyze_symbol(market: str, symbol: str, name: str = "", force: bool = False) -> dict:
    bars = _fetch_bars(market, symbol, 90)
    ind = compute_indicators(bars)
    if not ind:
        return {"ok": False, "error": "库内无足够日线数据"}

    out_path = DETAILS_DIR / f"{market}_{symbol}.json"
    cached = _read_json(out_path, {})
    prev_ind = cached.get("indicators") or {}
    # Change-gate: skip LLM if same trading date and <0.8% move
    if (
        not force
        and cached.get("ai")
        and prev_ind.get("latest_date") == ind.get("latest_date")
        and abs((ind.get("pct_chg") or 0) - (prev_ind.get("pct_chg") or 0)) < 0.8
    ):
        return {**cached, "cached": True, "usage": get_usage()}

    regime = _market_regime_check()
    prompt = json.dumps(
        {
            "t": f"{name or symbol}({market}:{symbol})",
            "ind": _slim_ind(ind),
            "reg": regime.get("regime"),
            "ovl": _overlap_brief()[:60],
            "news": _recent_policy_news(4),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    ai = _call_deepseek(SYS_PROMPT, prompt, tag=f"{market}:{symbol}", max_tokens=700)
    result = {
        "ok": True,
        "market": market,
        "symbol": symbol,
        "name": name or symbol,
        "updated_at": _now().isoformat(timespec="seconds"),
        "model": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
        "indicators": ind,
        "market_regime": regime,
        "ai": ai,
        "cached": False,
        "usage": get_usage(),
    }
    _write_json(out_path, result)
    return result


def _fx_brief() -> str:
    if not DB.exists():
        return "暂无"
    con = _ro_con()
    try:
        out = []
        for sym, nm in (("USDCNY", "美元兑人民币"), ("USDCNH", "离岸人民币"), ("DXY", "美元指数")):
            rows = con.execute(
                "SELECT date, close FROM bars_daily WHERE market='FX' AND symbol=? ORDER BY date DESC LIMIT 2",
                (sym,),
            ).fetchall()
            if rows and rows[0][1] is not None:
                c = float(rows[0][1])
                pct = round((c - float(rows[1][1])) / float(rows[1][1]) * 100, 2) if len(rows) > 1 and rows[1][1] else None
                out.append(f"{nm} {c:.4f}({pct:+}%)" if pct is not None else f"{nm} {c:.4f}")
        return "；".join(out) or "暂无"
    finally:
        con.close()


def _etf_ratio_brief() -> str:
    parts_out = []
    p = ROOT / "news" / "evidence" / "signals" / "300ETF占比_日频序列.csv"
    if p.exists():
        try:
            lines = [ln.strip() for ln in p.read_text(encoding="utf-8-sig").splitlines() if ln.strip()]
            if len(lines) >= 2:
                parts = lines[-1].split(",")
                parts_out.append(f"300ETF占比={parts[1]}% 合计={parts[2]}亿({parts[0]})")
        except Exception:
            pass
    m = _read_json(META / "nt_etf_matrix.json", {})
    if m.get("resonance"):
        parts_out.append(f"14只宽基矩阵:{m['resonance']}")
    return "；".join(parts_out) + "(代理≠实锤)" if parts_out else "暂无"


def _in_ai_window(now_dt: datetime | None = None) -> bool:
    """A-share AI active window: Mon-Fri 09:00-18:00 CST. Outside this window, data-only."""
    dt = now_dt or _now()
    if dt.weekday() >= 5:
        return False
    mins = dt.hour * 60 + dt.minute
    return (9 * 60) <= mins <= (18 * 60)


def refresh_home_cards(force: bool = False) -> dict:
    """Generate all 7 Top core-driver homepage cards in 1 combined deepseek-flash call."""
    cached = _read_json(CARDS_FILE, {})
    # Hard time-window gate for automated runs (manual force=True still allowed)
    if not force and not _in_ai_window():
        return {**cached, "cached": True, "skipped": "outside_9_18_window", "usage": get_usage()}
    idx_sh = compute_indicators(_fetch_bars("CN_INDEX", "000001", 90))
    idx_sz = compute_indicators(_fetch_bars("CN_INDEX", "399001", 90))
    idx_cy = compute_indicators(_fetch_bars("CN_INDEX", "399006", 90))
    idx_hs = compute_indicators(_fetch_bars("CN_INDEX", "000300", 90))
    idx_kc = compute_indicators(_fetch_bars("CN_INDEX", "000688", 90))
    regime = _market_regime_check()

    # Change-gate: skip LLM if same trading date, index moved <0.6%, and cache is <2 hours old
    prev_sh = cached.get("sh_pct")
    if not force and cached.get("updated_at") and len(cached.get("cards") or []) >= 6:
        try:
            age = (_now() - datetime.fromisoformat(cached["updated_at"])).total_seconds()
            same_day = cached.get("sh_date") == idx_sh.get("latest_date")
            small_move = prev_sh is not None and abs((idx_sh.get("pct_chg") or 0) - prev_sh) < 0.6
            if age < 1500 or (same_day and small_move and age < 7200):
                return {**cached, "cached": True, "usage": get_usage()}
        except Exception:
            pass

    # 1. Clean policy/macro/livelihood news (exclude company announcement format with "：")
    wl_items = _read_json(WATCHLIST_FILE, {"items": []}).get("items") or []
    wl_ctx = []
    for wi in wl_items[:15]:
        ind = compute_indicators(_fetch_bars(wi.get("market", "CN"), wi["symbol"], 90))
        if ind:
            wl_ctx.append({"sym": wi["symbol"], "name": wi.get("name") or wi["symbol"], "ind": _slim_ind(ind)})
    # Zero-LLM 6-dimension news pre-filter for watchlist stocks (incl. competition/substitution/hedging)
    wl_news_raw = match_watchlist_news(wl_items, max_per_stock=4)
    wl_news_ctx = {
        k: {
            "name": v["name"],
            "biz": v["business"],
            "ruler": v["valuation_ruler"],
            "comp": (v.get("dims") or {}).get("competition", {}).get("note", ""),
            "sub": (v.get("dims") or {}).get("substitution", {}).get("note", ""),
            "news": [
                {
                    "dim": h["dim_label"],
                    "kw": h["matched_kw"],
                    "hedge": h["hedge_words"],
                    "src": h["source"],
                    "title": h["title"],
                }
                for h in v["hits"]
            ],
        }
        for k, v in wl_news_raw.items()
        if v.get("hits")
    }

    macro_doc = _read_json(META / "macro_latest.json", {"items": []})
    macro_core = {
        x["key"]: f"{x.get('value')}{x.get('unit','')}"
        for x in (macro_doc.get("items") or [])
        if x.get("key") in ("CN10Y", "US10Y", "CN_US_10Y_SPREAD", "US_10Y_2Y_SPREAD", "CN_LPR1Y", "CN_LPR5Y", "CN_PMI_MFG")
    }

    fut_doc = _read_json(META / "futures_latest.json", {})
    fut_items = {x.get("symbol"): f"{x.get('name')} {x.get('price')}({x.get('pct_chg')}%)" for x in (fut_doc.get("items") or [])}
    erp_doc = _read_json(META / "hs300_erp_latest.json", {})
    erp_brief = f"ERP={erp_doc.get('erp_pct')}% 分位={erp_doc.get('pct_rank')}% ({erp_doc.get('zone','')})" if erp_doc.get("ok") else "暂无"
    ctx = {
        "sh": _slim_ind(idx_sh),
        "sz": _slim_ind(idx_sz),
        "hs300": _slim_ind(idx_hs),
        "cyb": _slim_ind(idx_cy),
        "kc50": _slim_ind(idx_kc) if idx_kc else "暂无",
        "reg": regime.get("regime"),
        "macro": macro_core,
        "erp": erp_brief,
        "fx": _fx_brief(),
        "a50": fut_items.get("A50", "暂无"),
        "oil_gold": "；".join(fut_items[k] for k in ("BRENT", "WTI", "SC0", "XAU", "COMEX_GC", "AU0") if k in fut_items) or "暂无",
        "etf_proxy": _etf_ratio_brief(),
        "ovl": _overlap_brief()[:60],
        "news": _recent_policy_news(5),
        "core_news": _recent_core_news(8),
        "watchlist": wl_ctx,
        "wl_news": wl_news_ctx,
    }
    sys_p = (
        "你是严谨的A股投研工作台总编，输出克制客观、通俗易懂的简体中文。\n"
        "请一次返回严格合法的 JSON 对象，包含 verdict、horizons（短中长三周期各自的大盘+自选简结与详读）、news_deep（核心资讯正反双视角+四维匹配）和 cards（7张要素卡）：\n"
        '{"verdict":{'
        '"direction":"偏多/震荡偏多/震荡轮动/震荡偏空/偏空",'
        '"horizon":"未来3-5个交易日",'
        '"confidence":"A/B/C",'
        '"risk_level":"low/mid/high",'
        '"conclusion":"综合内外部环境、中美利率/汇率、政策面、资金面、国家队代理信号，给出60-110字清晰结论；须区分预期差与消息本身",'
        '"advice":"20-40字可执行仓位/操作建议（高概率优先）",'
        '"falsification":"15-35字证伪/改变判断的观察条件",'
        '"watchlist_diag":[{"symbol":"代码","name":"名称","summary":"15-30字诊断(含估值标尺或PE/EPS风险)","advice":"10-22字建议","risk_level":"low/mid/high"}],'
        '"wl_news_links":[{"symbol":"代码","name":"名称","dim":"公司本体/板块与行业/一级上下游/二级上下游/竞争与份额/替代关系/政策面","impact":"利好/隐性利空/份额跃进/份额承压/替代风险/中性待验证","title":"简短新闻标题","chain":"一句话因果传导链","gap":"预期差提示","verify":"后续验证点"}]'
        '},'
        '"horizons":{'
        '"short":{"market_brief":"短线大盘核心结论&建议(25-45字)","market_detail":"短线大盘详细解读(120-220字，结合指数、量能、汇率、外盘、宽基资金与政策面写透彻)","wl_brief":"短线自选核心结论&建议(25-45字)","wl_detail":"短线自选详细解读(120-220字，分组点评A股/港股/美股全部自选股当前强弱与应对)"},'
        '"mid":{"market_brief":"中线大盘核心结论&建议(25-45字)","market_detail":"中线大盘详细解读(120-220字，结合近1月宽基资金增减、板块轮动、利率与汇率趋势)","wl_brief":"中线自选核心结论&建议(25-45字)","wl_detail":"中线自选详细解读(120-220字，点评自选股中期趋势与基本面支撑)"},'
        '"long":{"market_brief":"长线大盘核心结论&建议(25-45字)","market_detail":"长线大盘详细解读(120-220字，结合估值位置、股债对比与大资金底仓动向说人话)","wl_brief":"长线自选核心结论&建议(25-45字)","wl_detail":"长线自选详细解读(120-220字，点评自选股长期业绩增长与风险)"}'
        '},'
        '"news_deep":[{"title":"资讯标题","tag":"LPR/美联储/关税制裁/法案生效/宏观政策","published_at":"时间","pro_view":"正方观点(利好/机会逻辑,20-45字)","con_view":"反方观点(利空/压制逻辑,20-45字)","verdict_view":"明确观点输出(25-50字)","impact_market":"对大盘影响","impact_mood":"对市场情绪影响","impact_sector":"对自选股所在板块影响","impact_stock":"对自选股本身影响(无则写暂无直接关联)"}],'
        '"cards":['
        '{"id":"cn_market","title":"A股全局","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"stock:CN_INDEX:000001"},'
        '{"id":"cyb_kc","title":"创业板与科创板","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"stock:CN_INDEX:399006"},'
        '{"id":"fx_rate","title":"汇率与美元","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"futures"},'
        '{"id":"oil_gold","title":"石油与黄金","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"futures"},'
        '{"id":"core_etf","title":"核心ETF与国家队","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"nt"},'
        '{"id":"ftse_a50","title":"新加坡富时A50","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"futures"},'
        '{"id":"policy_news","title":"政策与股债信号","summary":"...","advice":"...","confidence":"A/B/C","risk_level":"low/mid/high","click_view":"news"}'
        "]}\n"
        "硬规则：\n"
        "1. 【去术语铁律】首页 verdict、horizons、cards 中严禁出现 RSI、MACD、KDJ、MA5/MA10/MA20、布林、量比、超买、超卖、空头排列等抽象技术术语！必须用大白话讲清楚具体是什么风险或机会（例如：连跌后暂无大资金接盘、短线连涨后获利盘多容易回踩、外盘和汇率压制资金流入、成交冷清跟风盘少）。技术指标数值只留在个股详情页查看。\n"
        "2. 每张 card summary 15-34字、advice 12-26字；弱市/高波动保守控仓；股债重合≠止跌确认；300ETF≠国家队实锤；C级禁仓位动词；禁止编造。\n"
        "2. 禁止使用“配置价值”“高估/低估区间”等晦涩金融术语，一律说人话：直接说明资金是在增持向好还是流出变差、当前处于大盘偏低还是偏高位置、对大盘走势是托底还是拖累。\n"
        "3. horizons 中短线/中线/长线的 wl_brief 与 wl_detail 必须统筹覆盖 watchlist 里的全部主要自选股（A股+港股+美股），严禁只写某一只；自选股诊断禁止写RSI/MACD/量比等技术术语，必须直接给出明确评级（买入试错/持有/观望/减仓/卖出/高危回避）和人话原因，如遇财务造假、立案调查、巨额亏损务必做显著风险提示。\n"
        "4. 投研框架：预期差>消息本身；区分杀估值(PE)与杀业绩(EPS)；坚持高概率优先+赔率思维。\n"
        "5. news_deep 从 core_news 中只选真正与A股大盘/情绪/自选板块或自选股有实质关联的1-4条（无关的坚决不写）；不要写新闻来源标签；pro_view/con_view/verdict_view 只写事件内容与基于内容的判断；impact_market/impact_mood/impact_sector/impact_stock 仅填写有实质关联的维度，无关联的直接留空字符串\"\"。\n"
        "6. 自选股联动：只解读 wl_news 里给出的真实命中消息(若为空则 wl_news_links 返回[])；遇官媒隐晦降温词(hedge非空，如进入协商/稳妥推进/审慎评估/放缓/不确定性)须审慎判定为「隐性利空」或「中性待验证」，严禁忽略或误判为利好；二/三级关联必须写清传导链并标明属逻辑推演。"
    )
    resp = _call_deepseek(sys_p, json.dumps(ctx, ensure_ascii=False, separators=(",", ":")), tag="home_verdict_v4", max_tokens=3400)
    cards = resp.get("cards") or []
    verdict = resp.get("verdict") or None
    horizons = resp.get("horizons") or {}
    news_deep = resp.get("news_deep") or []
    out = {
        "updated_at": _now().isoformat(timespec="seconds"),
        "model": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
        "market_regime": regime,
        "sh_date": idx_sh.get("latest_date"),
        "sh_pct": idx_sh.get("pct_chg"),
        "evidence": {
            "indices": f"上证 {idx_sh.get('latest_close')}({idx_sh.get('pct_chg')}%) · 深成 {idx_sz.get('latest_close')}({idx_sz.get('pct_chg')}%) · 沪深300 {idx_hs.get('latest_close')}({idx_hs.get('pct_chg')}%, RSI {idx_hs.get('rsi14')}) · 创业板 {idx_cy.get('latest_close')}({idx_cy.get('pct_chg')}%, RSI {idx_cy.get('rsi14')}) · 科创50 {idx_kc.get('latest_close') if idx_kc else '--'} ({idx_sh.get('latest_date')})",
            "regime_rule": f"沪深300 相对 MA20 判定={regime.get('regime')}｜近60日上涨占比={regime.get('up_ratio_60d')}%｜退化开关={'触发' if regime.get('degraded') else '未触发'}",
            "macro": " · ".join(f"{k}={v}" for k, v in macro_core.items()) or "暂无",
            "fx_futures": f"{_fx_brief()} ｜ {fut_items.get('A50','A50暂无')}",
            "etf_proxy": _etf_ratio_brief(),
            "overlap": _overlap_brief(),
            "policy_news_count": len(ctx.get("news") or []),
            "policy_news_sample": (ctx.get("news") or [])[:3],
        },
        "verdict": verdict,
        "horizons": horizons,
        "news_deep": news_deep,
        "cards": cards,
        "cached": False,
        "usage": get_usage(),
    }
    _write_json(CARDS_FILE, out)
    return out


HOT_TOPIC_SYS_PROMPT = (
    "你是严谨、有产业洞察力的投研分析总监，负责把全网持续发酵的热点事件拆解成完整的「5 维传导链推演」。\n"
    "分析模板参考（以「哈尔滨病猪肉」为例）：\n"
    "  ① 本行业直接冲击：可能对国内猪肉市场供给、屠宰检疫与消费信心形成冲击\n"
    "  ② 竞对与供给格局：进口猪肉供给与需求格局发生变化，合规大厂与进口渠道或承接份额\n"
    "  ③ 竞品/替代品需求：消费者可能转向牛肉、禽肉等替代蛋白，拉动替代品需求\n"
    "  ④ 关联行业与区域衍生：影响哈尔滨当地旅游特别是冰雪哈尔滨旺季口碑与客流\n"
    "  ⑤ 政府与监管表态：核查当地与主管部门是否已发声、定调严查还是安抚，后续关键观察点\n"
    "硬规则：\n"
    "1. 只依据给定热点标题、来源、样本文本与常识逻辑推演，严禁编造未核实的伤亡数字、官方文件号或具体股票业绩。\n"
    "2. 每条热点必须写满全部 5 个维度（direct_industry / competitor_supply / substitute_goods / adjacent_chain_region / gov_policy_stance），严禁留空或敷衍。\n"
    "3. 用通俗易懂的简体中文说人话，禁用晦涩术语。\n"
    "4. 必须严格输出合法 JSON 对象：\n"
    '{"updated_summary":"一句话概括当前全网持续热点主线(20-45字)",'
    '"items":[{'
    '"id":"原热点id",'
    '"topic":"精炼事件标题",'
    '"stage":"官媒定调/跨端共振/持续发酵/新发观察",'
    '"sources":["来源1","来源2"],'
    '"persist_label":"持续时长与跨端情况(如持续3.5小时·跨3端)",'
    '"direct_industry":"① 本行业直接冲击(30-65字)",'
    '"competitor_supply":"② 竞对与供给格局变化(30-65字)",'
    '"substitute_goods":"③ 竞品/替代品需求变化(30-65字)",'
    '"adjacent_chain_region":"④ 关联行业与区域衍生影响(30-65字)",'
    '"gov_policy_stance":"⑤ 政府与监管层表态(30-65字)",'
    '"winners":["受益方向1","受益方向2"],'
    '"losers":["受损方向1","受损方向2"],'
    '"market_watchlist_map":"对A股/港美股相关板块及自选股的影响(无直接关联自选则只写相关板块，严禁硬凑)",'
    '"verdict":"一句话定性：短期情绪脉冲还是中期基本面拐点(25-55字)"'
    "}]} "
)


def refresh_hot_topic_analysis(force: bool = False) -> dict:
    """Analyze top persistent hotspots using mandatory 5-dimension transmission framework."""
    tracker = _read_json(HOT_TRACKER_FILE, {})
    cached = _read_json(HOT_ANALYSIS_FILE, {})
    topics = tracker.get("topics") or []
    if not topics:
        return {**cached, "ok": False, "error": "暂无热点追踪数据，请先运行 ingest_hot_media.py", "usage": get_usage()}

    # Pick top 4 hotspots prioritizing persistent / cross-platform / official-media events
    picked = [t for t in topics if t.get("is_persistent")][:4]
    if len(picked) < 4:
        seen_ids = {t.get("id") for t in picked}
        for t in topics:
            if t.get("id") not in seen_ids:
                picked.append(t)
                seen_ids.add(t.get("id"))
            if len(picked) >= 4:
                break

    top3_ids = sorted(str(t.get("id") or "") for t in picked[:3])
    top3_pol = {str(t.get("id") or ""): bool(t.get("has_policy_voice") or t.get("has_official_media")) for t in picked[:3]}

    # Change-gate & quota protection: skip if cache <3h and top3 ids + official stance unchanged
    if not force and cached.get("updated_at") and (cached.get("items") or []):
        try:
            age = (_now() - datetime.fromisoformat(cached["updated_at"])).total_seconds()
            prev_ids = sorted(cached.get("top3_ids") or [])
            prev_pol = cached.get("top3_pol") or {}
            if age < 10800 and top3_ids == prev_ids and top3_pol == prev_pol:
                return {**cached, "ok": True, "cached": True, "usage": get_usage()}
        except Exception:
            pass

    # Prepare compact watchlist reference for mapping
    wl_items = _read_json(WATCHLIST_FILE, {"items": []}).get("items") or []
    wl_graph = _load_wl_graph()
    wl_ref = []
    for wi in wl_items[:15]:
        k = f"{str(wi.get('market') or 'CN').upper()}:{str(wi.get('symbol') or '').upper()}"
        biz = ((wl_graph.get(k) or {}).get("business") or "")[:36]
        wl_ref.append(f"{wi.get('name') or wi.get('symbol')}({wi.get('symbol')}):{biz}")

    payload_ctx = {
        "now": _now().strftime("%Y-%m-%d %H:%M"),
        "watchlist": wl_ref,
        "hotspots": [
            {
                "id": t.get("id"),
                "topic": t.get("topic"),
                "status": t.get("status"),
                "persist_hours": t.get("persist_hours"),
                "appear_count": t.get("appear_count"),
                "sources": t.get("sources"),
                "max_heat": t.get("max_heat"),
                "has_official_media": t.get("has_official_media"),
                "has_policy_voice": t.get("has_policy_voice"),
                "samples": [f"[{s.get('source')}] {s.get('title')}" for s in (t.get("samples") or [])[:4]],
            }
            for t in picked
        ],
    }
    resp = _call_deepseek(
        HOT_TOPIC_SYS_PROMPT,
        json.dumps(payload_ctx, ensure_ascii=False, separators=(",", ":")),
        tag="hot_topics_5d",
        max_tokens=2600,
    )
    items = resp.get("items") or []
    if not isinstance(items, list) or not items:
        raise RuntimeError("DeepSeek returned empty hotspot analysis items")

    out = {
        "ok": True,
        "updated_at": _now().isoformat(timespec="seconds"),
        "model": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
        "updated_summary": resp.get("updated_summary") or "",
        "top3_ids": top3_ids,
        "top3_pol": top3_pol,
        "items": items,
        "cached": False,
        "usage": get_usage(),
    }
    _write_json(HOT_ANALYSIS_FILE, out)
    return out


_QA_STOPWORDS = {
    "分析", "怎么", "如何", "什么", "是否", "今天", "现在", "当前", "帮我", "一下",
    "看看", "影响", "有没有", "可以", "应该", "风险", "财报", "公告", "新闻", "消息",
    "股票", "自选", "自选股", "大盘", "中线", "长线", "短线", "估值", "周期", "位置",
    "拆解", "持续", "热点", "传导", "维度", "排雷", "趋势", "操作", "建议", "判断",
    "为什么", "哪些", "哪个", "多少", "情况", "怎么样", "未来", "最近", "近期", "以及",
}


def _detect_stocks_in_question(question: str) -> list[dict]:
    """Match up to 2 stocks mentioned by code or Chinese name (watchlist first, then fundamentals_latest)."""
    q = (question or "").strip()
    if not q:
        return []
    q_up = q.upper()
    hits: list[dict] = []
    seen: set[str] = set()

    wl_items = _read_json(WATCHLIST_FILE, {"items": []}).get("items") or []
    for wi in wl_items:
        mkt = str(wi.get("market") or "CN").upper()
        sym = str(wi.get("symbol") or "").upper()
        nm = str(wi.get("name") or "").strip()
        key = f"{mkt}:{sym}"
        if key in seen:
            continue
        matched = False
        if sym and re.search(rf"(?<![A-Z0-9]){re.escape(sym)}(?![A-Z0-9])", q_up):
            matched = True
        elif nm and len(nm) >= 2 and nm in q:
            matched = True
        if matched:
            hits.append({"market": mkt, "symbol": sym, "name": nm or sym, "in_watchlist": True})
            seen.add(key)
            if len(hits) >= 2:
                return hits

    # Fallback: match 6-digit CN codes or 5-digit HK codes in fundamentals_latest
    fund = _read_json(META / "fundamentals_latest.json", {})
    fund_items = fund.get("items") if isinstance(fund, dict) else None
    if not isinstance(fund_items, dict):
        fund_items = fund if isinstance(fund, dict) else {}

    for m in re.finditer(r"(?<!\d)(\d{6})(?!\d)", q):
        sym = m.group(1)
        key = f"CN:{sym}"
        if key not in seen:
            rec = fund_items.get(sym) or {}
            nm = rec.get("name") or sym
            hits.append({"market": "CN", "symbol": sym, "name": nm, "in_watchlist": False})
            seen.add(key)
            if len(hits) >= 2:
                return hits

    for m in re.finditer(r"(?<!\d)(\d{5})(?!\d)", q):
        sym = m.group(1)
        key = f"HK:{sym}"
        if key not in seen:
            hits.append({"market": "HK", "symbol": sym, "name": sym, "in_watchlist": False})
            seen.add(key)
            if len(hits) >= 2:
                return hits

    return hits


def _extract_qa_keywords(question: str) -> list[str]:
    q = (question or "").strip()
    raw_tokens = re.findall(r"[A-Za-z0-9]{2,12}|[\u4e00-\u9fa5]{2,8}", q)
    kws: list[str] = []
    for tok in raw_tokens:
        if tok.isdigit() and len(tok) >= 5:
            continue
        if tok in _QA_STOPWORDS:
            continue
        if len(tok) > 4 and re.fullmatch(r"[\u4e00-\u9fa5]+", tok):
            # Split longer Chinese phrases into 2-char windows if needed
            for stop in _QA_STOPWORDS:
                tok = tok.replace(stop, " ")
            for part in tok.split():
                p = part.strip()
                if len(p) >= 2 and p not in _QA_STOPWORDS:
                    kws.append(p[:6])
        else:
            kws.append(tok)
    return list(dict.fromkeys(kws))[:6]


def _search_news_for_question(question: str, extra_kws: list[str] | None = None, limit: int = 8) -> list[dict]:
    if not DB.exists():
        return []
    kws = list(dict.fromkeys((extra_kws or []) + _extract_qa_keywords(question)))[:6]
    if not kws:
        return []
    con = _ro_con()
    try:
        rows = con.execute(
            "SELECT source, published_at, title, url FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - 2500 FROM news), 0) "
            "ORDER BY id DESC LIMIT 800"
        ).fetchall()
    finally:
        con.close()
    hits = []
    seen = set()
    for src, pub, title, url in rows:
        t = re.sub(r"^\[[^\]]+\]\s*", "", (title or "").strip())
        if not t or t in seen:
            continue
        if any(k.lower() in t.lower() for k in kws if len(k) >= 2):
            seen.add(t)
            hits.append({"source": src or "", "at": (pub or "")[:16], "title": t[:75]})
            if len(hits) >= limit:
                break
    return hits


QA_SYS_PROMPT = (
    "你是本地投研工作台的「统一 AI 投研助手」，必须用通俗易懂、温和客观的简体中文回答用户提问。\n"
    "硬规则：\n"
    "1. 严格依据传入的本地实时数据（大盘快照、财报排雷、真实主业PE、巨潮公告、持续热点、新闻、持仓）与常识逻辑作答，严禁编造数据、内幕或不存在的财报数字。\n"
    "2. 说人话：除非用户主动问技术指标，否则结论尽量少用 RSI/MACD/KDJ/布林等抽象术语，直接讲清楚机会、风险和应对动作。\n"
    "3. 若问题涉及具体股票：融合「财务排雷与真实主业PE + 近期公告/消息面 + 短中线位置与明日关键支撑/破位价 + 用户持仓（如有）」，给出明确观点。\n"
    "4. 若问题涉及热点事件或突发新闻（如食品安全、关税、新规、行业危机）：自动按 5 维传导链拆解——①本行业冲击 ②竞对与供给 ③竞品/替代品 ④关联行业与区域衍生 ⑤政府与监管表态。\n"
    "5. 股债重合仅作时间点参考，严禁写成「已止跌/底部确认」；300ETF 仅作资金代理，严禁写成「国家队实锤买入」。\n"
    "6. 必须严格输出合法 JSON 对象：\n"
    '{"conclusion":"20-55字一句话核心结论",'
    '"answer":"120-420字结构化清晰回答(可用换行和1、2、3分点)",'
    '"key_points":["关键依据或推演要点1","要点2","要点3"],'
    '"risk_tip":"20-60字风险提示或证伪观察条件"}'
)


def ask_research_assistant(question: str, history: list[dict] | None = None) -> dict:
    """Unified Q&A router that pulls local financials, announcements, hotspots, news & macro context."""
    q = (question or "").strip()[:400]
    if not q:
        return {"ok": False, "error": "问题不能为空"}

    used_sources: list[str] = []
    ctx: dict = {"question": q, "now": _now().strftime("%Y-%m-%d %H:%M")}

    # 1. Market & cycle snapshot
    ai_cards = _read_json(CARDS_FILE, {})
    erp_doc = _read_json(META / "hs300_erp_latest.json", {})
    lc_doc = _read_json(META / "long_cycle_latest.json", {})
    nt_doc = _read_json(META / "nt_etf_matrix.json", {})
    mkt_snap = {}
    if ai_cards.get("verdict"):
        v = ai_cards["verdict"]
        mkt_snap["verdict"] = {
            "direction": v.get("direction"),
            "conclusion": v.get("conclusion"),
            "advice": v.get("advice"),
        }
        mkt_snap["updated_at"] = ai_cards.get("updated_at")
    if ai_cards.get("horizons"):
        hz = ai_cards["horizons"]
        mkt_snap["horizons_brief"] = {
            k: {"market": (hz.get(k) or {}).get("market_brief"), "wl": (hz.get(k) or {}).get("wl_brief")}
            for k in ("short", "mid", "long")
        }
    if erp_doc.get("ok"):
        mkt_snap["erp"] = f"沪深300 ERP={erp_doc.get('erp_pct')}% 分位={erp_doc.get('pct_rank')}% ({erp_doc.get('zone','')})"
    if lc_doc:
        mkt_snap["long_cycle"] = {
            "summary": lc_doc.get("summary") or lc_doc.get("verdict") or "",
            "valuation": lc_doc.get("valuation") or {},
            "macro_cycle": lc_doc.get("macro_cycle") or {},
        }
    if nt_doc.get("resonance"):
        mkt_snap["broad_etf_matrix"] = f"{nt_doc.get('resonance')}（代理≠实锤）"
    if mkt_snap:
        ctx["market_snapshot"] = mkt_snap
        used_sources.append("大盘与长周期估值")

    # 2. Watchlist compact overview
    wl_items = _read_json(WATCHLIST_FILE, {"items": []}).get("items") or []
    if wl_items:
        ctx["watchlist_overview"] = [
            f"{w.get('name') or w.get('symbol')}({w.get('market','CN')}:{w.get('symbol')})"
            for w in wl_items[:15]
        ]

    # 3. Matched stocks deep profile (financials + announcements + tech + position)
    matched_stocks = _detect_stocks_in_question(q)
    cninfo_doc = _read_json(META / "cninfo_latest.json", {})
    cninfo_items = cninfo_doc.get("items") or []
    positions = _read_json(META / "watchlist_positions.json", {})
    fund_doc = _read_json(META / "fundamentals_latest.json", {})
    fund_map = fund_doc.get("items") if isinstance(fund_doc.get("items"), dict) else fund_doc
    regime = _market_regime_check()
    ref_bear = regime.get("regime") in ("震荡偏空", "偏空")

    stock_profiles = []
    extra_news_kws: list[str] = []
    if matched_stocks:
        try:
            import stock_diagnosis as sd
        except Exception:
            sd = None
        for st in matched_stocks:
            m, s, nm = st["market"], st["symbol"], st["name"]
            extra_news_kws.extend([nm, s])
            prof: dict = {"market": m, "symbol": s, "name": nm}
            bars = _fetch_bars(m, s, 120)
            if bars:
                prof["latest_date"] = bars[-1].get("date")
                prof["latest_close"] = bars[-1].get("close")
                if len(bars) >= 2 and bars[-2].get("close"):
                    prof["pct_chg"] = round((float(bars[-1]["close"]) - float(bars[-2]["close"])) / float(bars[-2]["close"]) * 100, 2)
            # Market cap from fundamentals_latest if available
            frec = fund_map.get(s) if isinstance(fund_map, dict) else None
            mkt_cap_yi = None
            if isinstance(frec, dict):
                mc = frec.get("market_cap_yi") or frec.get("total_mv_yi")
                if mc:
                    try:
                        mkt_cap_yi = float(mc)
                    except Exception:
                        mkt_cap_yi = None
                elif frec.get("total_mv"):
                    try:
                        mkt_cap_yi = round(float(frec["total_mv"]) / 1e8, 2)
                    except Exception:
                        mkt_cap_yi = None
            if sd is not None:
                try:
                    fd = sd.compute_financial_diagnosis(
                        m, s, ROOT, cur_close=prof.get("latest_close"), mkt_cap_yi=mkt_cap_yi
                    )
                    if fd.get("ok"):
                        kv = fd.get("metrics") or {}
                        prof["financial_diag"] = {
                            "report": fd.get("report_label"),
                            "verdict": fd.get("verdict"),
                            "summary": fd.get("summary"),
                            "red_flags": [
                                f"[{x.get('grade')}|{x.get('status')}] {x.get('name')}: {x.get('value')} - {x.get('detail')}"
                                for x in (fd.get("red_flags") or [])[:6]
                            ],
                            "metrics": {
                                k: kv.get(k)
                                for k in ("rev_yi", "rev_yoy", "np_parent_yi", "np_yoy", "core_np_yi", "core_pe", "paper_ratio", "net_cash_ratio", "sales_cash_ratio", "inv_asset_pct", "debt_asset_pct", "rd_pct", "rd_yi")
                                if kv.get(k) is not None
                            },
                            "valuation_ruler": fd.get("valuation_ruler") or "",
                            "seasonality": (fd.get("seasonality") or {}).get("latest_note") or "",
                        }
                        if "财务排雷" not in used_sources:
                            used_sources.append("财务排雷")
                except Exception:
                    pass
                try:
                    if bars:
                        dd = sd.compute_stock_deep_diag(m, s, bars, [], ref_bear)
                        if dd.get("ok"):
                            prof["deep_diag"] = {
                                "total_score": dd.get("total_score"),
                                "verdict": dd.get("verdict"),
                                "patterns": dd.get("patterns"),
                                "triggers": dd.get("triggers"),
                                "monthly_state": (dd.get("regime") or {}).get("monthly_state"),
                            }
                            if "个股诊断" not in used_sources:
                                used_sources.append("个股诊断")
                except Exception:
                    pass
            # Position info
            pos = positions.get(f"{m}:{s}") if isinstance(positions, dict) else None
            if pos:
                prof["user_position"] = pos
                if "我的持仓" not in used_sources:
                    used_sources.append("我的持仓")
            # CNINFO announcements for this stock
            st_anns = [
                f"{a.get('date') or ''} {a.get('title') or ''}".strip()
                for a in cninfo_items
                if str(a.get("symbol") or "").upper() == s or (nm and nm in str(a.get("name") or ""))
            ][:6]
            if st_anns:
                prof["announcements"] = st_anns
                if "巨潮公告" not in used_sources:
                    used_sources.append("巨潮公告")
            stock_profiles.append(prof)
        ctx["matched_stocks"] = stock_profiles

    # 4. General recent announcements when user asks about announcements/risks
    if not matched_stocks and any(w in q for w in ("公告", "中标", "辞职", "减持", "立案", "违约", "风险")):
        ctx["recent_announcements"] = [
            f"[{a.get('tag')}|{a.get('symbol')} {a.get('name')}] {a.get('title')}"
            for a in cninfo_items[:8]
        ]
        if cninfo_items:
            used_sources.append("巨潮公告")

    # 5. Persistent hotspots & 5D analysis
    ht_doc = _read_json(HOT_TRACKER_FILE, {})
    hta_doc = _read_json(HOT_ANALYSIS_FILE, {})
    if ht_doc.get("topics"):
        ctx["hot_topics"] = [
            f"[{t.get('status')}|跨{t.get('source_count')}端] {t.get('topic')}"
            for t in (ht_doc.get("topics") or [])[:6]
        ]
        used_sources.append("持续热点追踪")
    if hta_doc.get("items"):
        ctx["hot_topics_5d_summary"] = hta_doc.get("updated_summary") or ""

    # 6. Targeted news search
    rel_news = _search_news_for_question(q, extra_kws=extra_news_kws, limit=8)
    if rel_news:
        ctx["related_news"] = rel_news
        used_sources.append("实时新闻库")

    # 7. Recent conversation history (compact, last 4 turns)
    if history and isinstance(history, list):
        slim_h = []
        for h in history[-4:]:
            if isinstance(h, dict) and h.get("role") in ("user", "assistant"):
                slim_h.append({"role": h["role"], "text": str(h.get("text") or "")[:180]})
        if slim_h:
            ctx["history"] = slim_h

    resp = _call_deepseek(
        QA_SYS_PROMPT,
        json.dumps(ctx, ensure_ascii=False, separators=(",", ":")),
        tag="qa_ask",
        max_tokens=1400,
    )
    return {
        "ok": True,
        "question": q,
        "used_sources": used_sources,
        "matched_stocks": [f"{x['name']}({x['symbol']})" for x in matched_stocks],
        "conclusion": str(resp.get("conclusion") or "").strip(),
        "answer": str(resp.get("answer") or "").strip(),
        "key_points": [str(x).strip() for x in (resp.get("key_points") or []) if str(x).strip()][:5],
        "risk_tip": str(resp.get("risk_tip") or "").strip(),
        "updated_at": _now().isoformat(timespec="seconds"),
        "usage": get_usage(),
    }


def main() -> int:
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--cards", action="store_true", help="refresh 4 homepage summary cards (1 LLM call)")
    ap.add_argument("--watchlist", action="store_true", help="also refresh watchlist symbol analyses")
    ap.add_argument("--hotspots", action="store_true", help="analyze persistent hotspots with 5-dimension transmission framework")
    ap.add_argument("--symbol", default="", help="analyze single symbol")
    ap.add_argument("--market", default="CN")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    out = {}
    if args.symbol:
        out["symbol"] = analyze_symbol(args.market, args.symbol, force=args.force)
    elif args.hotspots:
        out["hotspots"] = refresh_hot_topic_analysis(force=args.force)
        if args.cards:
            out["cards"] = refresh_home_cards(force=args.force)
    else:
        if args.cards or not args.watchlist:
            out["cards"] = refresh_home_cards(force=args.force)
        if args.watchlist:
            wl = _read_json(WATCHLIST_FILE, {"items": []}).get("items") or []
            out["watchlist"] = [
                analyze_symbol(i.get("market", "CN"), i["symbol"], i.get("name", ""), force=args.force)
                for i in wl
            ]
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
