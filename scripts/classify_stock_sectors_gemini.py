#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
使用 Gemini 研判全部自选股的多维度板块归属、市场属性标签（如中概股/恒生科技/高股息）及真实联动板块。
输出到 meta/stock_sectors_gemini.json，供看板与个股分析报告直接读取，替代粗糙的单关键词硬编码。
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List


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


def call_gemini(api_key: str, prompt: str, models: List[str], timeout: int = 90) -> tuple[Dict[str, Any], str]:
    last_err: Exception | None = None
    for m in models:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{urllib.parse.quote(m)}:generateContent?key={urllib.parse.quote(api_key)}"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": 0.15,
                "responseMimeType": "application/json",
            },
        }
        req = urllib.request.Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            text = raw["candidates"][0]["content"]["parts"][0]["text"]
            return json.loads(text), m
        except Exception as e:
            last_err = e
            time.sleep(0.5)
    raise RuntimeError(f"Gemini 调用失败: {last_err}")


def main() -> None:
    root = resolve_root()
    meta_dir = root / "meta"
    env = load_env(root / ".secrets" / "env")
    api_key = env.get("GEMINI_API_KEY") or os.environ.get("GEMINI_API_KEY", "")
    if not api_key:
        raise RuntimeError("未在 .secrets/env 找到 GEMINI_API_KEY")

    # 读取当前自选股列表
    wl_path = meta_dir / "dashboard_watchlist.json"
    if wl_path.exists():
        wl_raw = json.loads(wl_path.read_text(encoding="utf-8"))
        wl_items = wl_raw.get("items") if isinstance(wl_raw, dict) else wl_raw
    else:
        with urllib.request.urlopen("http://127.0.0.1:8088/api/overview", timeout=10) as r:
            wl_items = json.loads(r.read().decode("utf-8")).get("watchlist") or []

    # 读取已有行业参考（如东财 F10 行业）
    f10_cache = {}
    f10_path = meta_dir / "em_f10_profiles.json"
    if f10_path.exists():
        try:
            f10_cache = json.loads(f10_path.read_text(encoding="utf-8"))
        except Exception:
            pass

    # 读取看板现有 16 个 A 股板块 ETF 名称，方便 Gemini 明确区分“是否真的对应”
    sec_path = meta_dir / "sectors_latest.json"
    etf_names: List[str] = []
    if sec_path.exists():
        try:
            sd = json.loads(sec_path.read_text(encoding="utf-8"))
            etf_names = sorted({str(x.get("name")) for x in (sd.get("hot") or []) + (sd.get("core") or []) if x.get("name")})
        except Exception:
            pass

    stock_lines = []
    for w in wl_items or []:
        mkt = str(w.get("market") or "CN").upper()
        sym = str(w.get("symbol") or "").upper()
        nm = str(w.get("name") or sym)
        f10 = f10_cache.get(f"{mkt}:{sym}") or f10_cache.get(sym) or {}
        em_ind = str(f10.get("em_industry") or "")
        stock_lines.append(f"- key={mkt}:{sym} | 市场={mkt} | 代码={sym} | 名称={nm}" + (f" | 东财行业={em_ind}" if em_ind else ""))

    prompt = f"""你是资深跨市场（A股/港股/美股）行业研究专家。请对以下全部自选股逐一研判其**真实主业板块、多板块交叉属性、市场资金属性标签**。

【严苛准确性铁律】
1. 必须基于公司真实的营收构成和核心主营业务判断，严禁张冠李戴！
   - 例如：中国中车(601766)的核心主业是**轨道交通装备/高铁设备**，绝不是军工！
   - 例如：携程(TCOM)同时具备**在线旅游/OTA**与**互联网科技**双板块属性，且带有**中概股**市场属性！
   - 例如：小米集团-W(01810)同时横跨**消费电子/智能手机、新能源汽车、智能家居IoT、人工智能**，且具备**港股科技/恒生科技**属性！
2. 每只股票给出：
   - `primary_sector`: 最核心、最准确的主业板块（1个，简洁中文，2~8字）
   - `sectors`: 完整多板块标签数组（2~4个，包含主板块与重要交叉板块，按主营重要度排序）
   - `market_tags`: 市场与风格属性数组（1~3个，例如：沪深主板、北交所专精特新、港股通/恒生科技、中概股、美股AI龙头、高股息防御、出海概念 等）
   - `matched_etf_names`: 仅从下列看板现有 A 股板块 ETF 池中选择**真正高度相关**的（可为空数组 `[]`，**宁缺毋滥，绝不强行硬凑**，例如轨道交通装备在现有池中没有轨交ETF就必须返回 `[]`，绝不能填军工！）：
     现有板块 ETF 池：{json.dumps(etf_names, ensure_ascii=False)}
   - `rationale`: 一句话大白话说明主营业务与为什么归入这些板块（30~60字）

【待研判自选股列表】
{chr(10).join(stock_lines)}

【严格输出如下 JSON 格式（不要额外说明文字）】
{{
  "items": {{
    "CN:601766": {{
      "name": "中国中车",
      "primary_sector": "轨道交通装备",
      "sectors": ["轨道交通装备", "高端制造", "一带一路轨交"],
      "market_tags": ["沪深主板", "轨交核心配套"],
      "matched_etf_names": [],
      "rationale": "..."
    }}
  }}
}}"""

    models = [
        env.get("GEMINI_MODEL_FAST") or "gemini-3.5-flash",
        "gemini-3.5-flash-lite",
        "gemini-flash-latest",
    ]
    # 去重保序
    uniq_models = []
    for m in models:
        if m and m not in uniq_models:
            uniq_models.append(m)

    data, used_model = call_gemini(api_key, prompt, uniq_models)
    items = data.get("items") if isinstance(data, dict) else {}
    out_doc = {
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "model": used_model,
        "count": len(items),
        "items": items,
    }
    out_path = meta_dir / "stock_sectors_gemini.json"
    out_path.write_text(json.dumps(out_doc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"OK model={used_model} count={len(items)} -> {out_path}")
    for k, v in items.items():
        print(f"  {k} {v.get('name')}: 主={v.get('primary_sector')} | 多板块={v.get('sectors')} | 属性={v.get('market_tags')} | ETF={v.get('matched_etf_names')}")


if __name__ == "__main__":
    main()
