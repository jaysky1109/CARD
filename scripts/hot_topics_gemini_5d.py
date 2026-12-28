#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Gemini 高敏感度 · 热点 5 维传导链深度分析脚本
功能：
  1. 读取 NAS .secrets/env 中的 GEMINI_API_KEY，调用 Gemini 3.5 模型（纯标准库，零依赖）；
  2. 双雷达高敏感筛选：
     - 雷达 A（突发飙升插队）：<6h 但跨>=3端，或命中高危黑天鹅/政策敏感词，立刻插队分析；
     - 雷达 B（S级持续热点）：>=6h 且跨>=4端或官媒下场定调，重点深挖事态拐点；
  3. 严格按 5 维传导链（本行业冲击 / 竞对与进出口供给 / 替代品需求 / 关联行业与区域衍生 / 政府监管表态）
     + 50万三层仓位映射（PART1 战略核心 / PART2 银行水电ETF对冲 / PART3 14:30短线雷达）输出；
  4. 结果完全兼容现有看板 Schema，直接写入 meta/hot_topics_analysis.json。
"""
from __future__ import annotations

import argparse
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Tuple


SENSITIVE_KEYWORDS = (
    "病猪", "食品安全", "中毒", "疫情", "停产", "爆炸", "火灾", "断供",
    "关税", "制裁", "出口管制", "反制", "降息", "降准", "特别国债", "财政",
    "立案", "清盘", "暴雷", "违约", "退市", "重组", "并购", "涨价", "限产",
    "芯片", "算力", "人工智能", "储能", "电网", "银行", "水电", "文旅",
)

OFFICIAL_SOURCES = ("新华网", "央视", "新闻联播", "人民日报", "澎湃新闻")

# 关键宏观预期变盘日历（可按季度维护）
MACRO_CALENDAR = [
    ("2027-01-08", "美国非农就业数据（验证劳动力紧缺与失业率）"),
    ("2027-01-13", "美国12月CPI通胀数据（油价/租金低基数考验）"),
    ("2027-01-26", "美联储1月议息会议（验证加息峰值与点阵图）"),
]


def load_macro_context(meta_dir: Path) -> str:
    """读取 NAS 实时期货与全球锚点 + 近期宏观日历，作为 Gemini 证伪哨兵输入。"""
    lines: List[str] = []
    fut_path = meta_dir / "futures_latest.json"
    if fut_path.exists():
        try:
            fut = json.loads(fut_path.read_text(encoding="utf-8"))
            items = fut.get("items") or fut.get("quotes") or (fut if isinstance(fut, list) else [])
            if isinstance(fut, dict) and not items:
                for v in fut.values():
                    if isinstance(v, list):
                        items.extend(v)
            watch_kws = ("A50", "原油", "布伦特", "WTI", "黄金", "纳指", "人民币", "美元", "铜")
            picked_fut = []
            for it in items:
                if not isinstance(it, dict):
                    continue
                nm = str(it.get("name") or it.get("symbol") or "")
                if any(k in nm for k in watch_kws):
                    p = it.get("price") or it.get("close")
                    chg = it.get("pct_chg") or it.get("pct")
                    picked_fut.append(f"{nm}:{p}({chg}%)")
            if picked_fut:
                lines.append("实时跨资产哨兵: " + " | ".join(picked_fut[:10]))
        except Exception:
            pass

    today_str = datetime.now().strftime("%Y-%m-%d")
    upcoming = [f"{d} {desc}" for d, desc in MACRO_CALENDAR if d >= today_str][:3]
    if upcoming:
        lines.append("近期宏观预期变盘日: " + "；".join(upcoming))
    return "\n".join(lines) if lines else "暂无额外宏观锚点数据"


def resolve_root() -> Path:
    env = os.environ.get("STOCK_ROOT", "").strip()
    if env:
        return Path(env)
    return Path(__file__).resolve().parent.parent


def load_env(env_path: Path) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if not env_path.exists():
        return out
    for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def select_topics(topics: List[Dict[str, Any]], max_surge: int = 2, max_persist: int = 3) -> List[Tuple[str, Dict[str, Any]]]:
    surge_cands: List[Tuple[float, Dict[str, Any]]] = []
    persist_cands: List[Tuple[float, Dict[str, Any]]] = []

    for t in topics:
        title = str(t.get("topic") or "")
        hrs = float(t.get("persist_hours") or 0.0)
        srcs = t.get("sources") or []
        n_src = len(srcs)
        cnt = int(t.get("appear_count") or 1)
        hit_kw = any(kw in title for kw in SENSITIVE_KEYWORDS)
        has_off = any(s in OFFICIAL_SOURCES for s in srcs)

        # 雷达 A：突发飙升（刚出来但跨多端，或命中高危/核心赛道词且跨>=2端）
        if hrs <= 8.0 and (n_src >= 3 or (hit_kw and n_src >= 2)):
            score = n_src * 30 + (40 if hit_kw else 0) + min(cnt, 50)
            surge_cands.append((score, t))
        # 雷达 B：持续热点（持续>=6h 且跨>=4端，或官媒定调）
        elif hrs >= 6.0 and (n_src >= 4 or has_off):
            score = n_src * 25 + min(hrs, 72) * 0.6 + (25 if hit_kw else 0) + (15 if has_off else 0)
            persist_cands.append((score, t))

    surge_cands.sort(key=lambda x: x[0], reverse=True)
    persist_cands.sort(key=lambda x: x[0], reverse=True)

    picked: List[Tuple[str, Dict[str, Any]]] = []
    seen = set()
    for _, t in surge_cands[:max_surge]:
        tid = t.get("id")
        if tid not in seen:
            seen.add(tid)
            picked.append(("突发飙升", t))
    for _, t in persist_cands:
        if len(picked) >= max_surge + max_persist:
            break
        tid = t.get("id")
        if tid not in seen:
            seen.add(tid)
            picked.append(("S级持续热点", t))
    return picked


def call_gemini(api_key: str, model: str, prompt: str, timeout: int = 60) -> Tuple[Dict[str, Any], Dict[str, Any], str]:
    fallback_chain = []
    for m in (model, "gemini-3.5-flash-lite", "gemini-flash-latest"):
        if m and m not in fallback_chain:
            fallback_chain.append(m)
    last_err: Exception = RuntimeError("no model")
    for cur_model in fallback_chain:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{cur_model}:generateContent?key={urllib.parse.quote(api_key)}"
        body = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": 0.35,
                "responseMimeType": "application/json",
            },
        }
        req = urllib.request.Request(
            url,
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            text = raw["candidates"][0]["content"]["parts"][0]["text"]
            usage = raw.get("usageMetadata") or {}
            return json.loads(text), usage, cur_model
        except Exception as e:
            last_err = e
            time.sleep(0.5)
    raise last_err


def build_prompt(picked: List[Tuple[str, Dict[str, Any]]], macro_ctx: str = "") -> str:
    topic_lines = []
    for tag, t in picked:
        hrs = float(t.get("persist_hours") or 0.0)
        srcs = t.get("sources") or []
        topic_lines.append(
            f"- id={t.get('id')} | 类型={tag} | 标题={t.get('topic')} | 持续={hrs:.1f}小时 | 跨{len(srcs)}端({','.join(srcs[:6])}) | 出现{t.get('appear_count')}次"
        )

    return f"""你是顶级 A 股产业链与宏观博弈分析师。请对以下热点事件做**高敏感度、穿透二阶/三阶衍生效应、且具备严格红蓝辩证防伪因果能力**的 5 维传导链拆解。

【当前宏观锚点与预期变盘日历】
{macro_ctx}

【推理深度标杆示例（例如：哈尔滨病猪肉事件）】
- ① 本行业直接冲击：冲击国内生猪/冷鲜肉消费信心，短期压制国内中小屠宰与生猪价格；
- ② 竞对与进出口供给：未受波及的检疫严苛头部猪企 + 海外进口猪肉贸易商迎来替代供给机会；
- ③ 替代品与竞品需求：消费者转向牛肉、禽肉、水产，拉动肉牛/白羽鸡板块短期替代需求；
- ④ 关联行业与区域衍生：跨行业重创哈尔滨冰雪旅游口碑，波及东北文旅景区、酒店与航线；同时利好食品检疫/冷链溯源设备；
- ⑤ 政府与监管层表态：盯紧地方政府是“个案辟谣安抚”还是“全行业严查整顿”，识别官媒委婉降温词。

【防偏听与防伪因果铁律（必须严格遵守）】
1. 严禁写四平八稳的通稿废话！每一维必须给出具体传导逻辑与 A 股细分行业。
2. 必须区分“长周期慢变量（给 PART1/PART2 看）”与“3天情绪节奏（给 PART3 看）”，严禁用10年宏大叙事指导明天短线买卖。
3. 必须写出「反方辩证与证伪哨兵」：明确指出该逻辑是“强因果”还是“仅特定时段/区域的相关性”，并给出具体的市场证伪条件（例如油价/汇率/成交量/公告出现什么信号即证伪）。

【待分析热点列表】
{chr(10).join(topic_lines)}

【严格输出如下 JSON 格式（简体中文，不要额外文字）】
{{
  "updated_summary": "一句话高度凝练今日核心热点主线与最大暗雷（不超过80字）",
  "items": [
    {{
      "id": "与输入一致的id",
      "topic": "热点标题",
      "trigger_type": "突发飙升 或 S级持续热点",
      "stage": "初现发酵 / 跨端爆发 / 官媒定调 / 情绪拐点",
      "direct_industry": "① 本行业直接冲击：...",
      "competitor_supply": "② 竞对与进出口供给：...",
      "substitute_goods": "③ 替代品与竞品需求：...",
      "adjacent_chain_region": "④ 关联行业与区域衍生：...",
      "gov_policy_stance": "⑤ 政府与监管层表态：...",
      "winners": ["具体受益细分1", "具体受益细分2"],
      "losers": ["具体受损细分1", "具体受损细分2"],
      "horizon_split": "长周期逻辑(PART1/2): ... | 短周期节奏(PART3): ...",
      "counter_falsification": "反方辩证与证伪哨兵：说明适用边界/伪因果风险，以及具体证伪信号",
      "market_watchlist_map": "对A股具体板块与资金轮动的影响判断",
      "portfolio_3part_map": "PART1(战略核心): ... | PART2(银行/水电/储能ETF对冲): ... | PART3(14:30短线避雷/关注): ...",
      "verdict": "一句话毒辣定性（明确短期情绪脉冲 vs 中期基本面拐点，以及证伪观察点）"
    }}
  ]
}}"""


def main() -> None:
    parser = argparse.ArgumentParser(description="Gemini 高敏感 5 维热点传导链分析")
    parser.add_argument("--force", action="store_true", help="忽略时间门控强制重新分析")
    parser.add_argument("--model", default="", help="手动指定模型名")
    args = parser.parse_args()

    t0 = time.time()
    root = resolve_root()
    meta_dir = root / "meta"
    env = load_env(root / ".secrets" / "env")
    api_key = env.get("GEMINI_API_KEY") or os.environ.get("GEMINI_API_KEY", "")
    if not api_key:
        raise RuntimeError("未在 .secrets/env 找到 GEMINI_API_KEY")

    model = args.model or env.get("GEMINI_MODEL_DEEP") or "gemini-3.5-flash"

    tracker_path = meta_dir / "hot_topics_tracker.json"
    out_path = meta_dir / "hot_topics_analysis.json"
    tracker = json.loads(tracker_path.read_text(encoding="utf-8"))
    topics = tracker.get("topics") or []

    picked = select_topics(topics, max_surge=2, max_persist=3)
    if not picked:
        print("[hot_topics_gemini_5d] 当前无满足突发/持续阈值的热点，跳过。")
        return

    picked_ids = [t.get("id") for _, t in picked]
    has_surge = any(tag == "突发飙升" for tag, _ in picked)

    # 变化门控：若无新突发且 ID 集合未变且距上次分析 < 2 小时，则省额度跳过
    if not args.force and out_path.exists():
        try:
            prev = json.loads(out_path.read_text(encoding="utf-8"))
            prev_ids = [it.get("id") for it in (prev.get("items") or [])]
            prev_ts = prev.get("updated_at", "")
            if prev_ts:
                dt_prev = datetime.fromisoformat(prev_ts.replace("+08:00", ""))
                age_min = (datetime.now() - dt_prev).total_seconds() / 60.0
                if (not has_surge) and set(prev_ids) == set(picked_ids) and age_min < 120:
                    print(f"[hot_topics_gemini_5d] 无新突发且热点未变化(距上次{age_min:.0f}分)，门控跳过。")
                    return
        except Exception:
            pass

    macro_ctx = load_macro_context(meta_dir)
    prompt = build_prompt(picked, macro_ctx=macro_ctx)
    parsed, usage, used_model = call_gemini(api_key, model, prompt)
    model = used_model

    # 补全原始元数据字段以 100% 兼容现有看板
    picked_map = {t.get("id"): (tag, t) for tag, t in picked}
    enriched_items = []
    for it in parsed.get("items") or []:
        tid = it.get("id")
        tag, raw_t = picked_map.get(tid, ("S级持续热点", {}))
        hrs = float(raw_t.get("persist_hours") or 0.0)
        srcs = raw_t.get("sources") or []
        it["trigger_type"] = it.get("trigger_type") or tag
        it["sources"] = srcs
        it["persist_hours"] = round(hrs, 1)
        it["persist_label"] = f"持续{hrs:.1f}小时·跨{len(srcs)}端"
        enriched_items.append(it)

    now_iso = datetime.now().strftime("%Y-%m-%dT%H:%M:%S+08:00")
    out_payload = {
        "ok": True,
        "updated_at": now_iso,
        "model": model,
        "updated_summary": parsed.get("updated_summary") or "",
        "top3_ids": [x.get("id") for x in enriched_items[:3]],
        "top3_pol": {x.get("id"): True for x in enriched_items[:3]},
        "items": enriched_items,
        "cached": False,
        "usage": {
            "date": datetime.now().strftime("%Y-%m-%d"),
            "model": model,
            "tokens_in": usage.get("promptTokenCount", 0),
            "tokens_out": usage.get("candidatesTokenCount", 0),
            "elapsed_sec": round(time.time() - t0, 2),
            "updated_at": now_iso,
        },
    }

    tmp_path = out_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(out_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(out_path)
    print(f"[hot_topics_gemini_5d] 完成! 模型={model} | 分析={len(enriched_items)}条 | 耗时={time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
