#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
统一单模型 LLM 客户端（纯 Python 标准库，零第三方依赖）。
不绑定特定厂商：只需配置 LLM_API_KEY + LLM_BASE_URL + LLM_MODEL，
即可接入任何 OpenAI 兼容接口（Gemini / DeepSeek / 通义千问 / 智谱 / Kimi / OpenAI / 本地 Ollama 等）。
"""
from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional


def load_env_file(env_path: Path) -> Dict[str, str]:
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


def resolve_llm_config(root: Optional[Path] = None) -> Dict[str, str]:
    env: Dict[str, str] = {}
    if root:
        for cand in (root / ".env", root / ".secrets" / "env"):
            if cand.exists():
                env.update(load_env_file(cand))
    env.update({k: v for k, v in os.environ.items() if v})

    api_key = env.get("LLM_API_KEY") or env.get("GEMINI_API_KEY") or env.get("DEEPSEEK_API_KEY") or ""
    base_url = env.get("LLM_BASE_URL") or ""
    model = env.get("LLM_MODEL") or ""

    if not base_url:
        if env.get("GEMINI_API_KEY") and not env.get("LLM_API_KEY"):
            base_url = "https://generativelanguage.googleapis.com/v1beta/openai"
            model = model or env.get("GEMINI_MODEL") or "gemini-3.5-flash"
        elif env.get("DEEPSEEK_API_KEY") and not env.get("LLM_API_KEY"):
            base_url = env.get("DEEPSEEK_BASE_URL") or "https://api.deepseek.com/v1"
            model = model or env.get("DEEPSEEK_MODEL") or "deepseek-chat"
        else:
            base_url = "https://api.openai.com/v1"
            model = model or "gpt-4o-mini"

    return {
        "api_key": api_key,
        "base_url": base_url.rstrip("/"),
        "model": model or "gpt-4o-mini",
    }


def chat_json(prompt: str, system_prompt: str = "", root: Optional[Path] = None, temperature: float = 0.2, timeout: int = 90) -> Dict[str, Any]:
    """调用任意 OpenAI 兼容单模型并返回解析后的 JSON 对象。"""
    cfg = resolve_llm_config(root)
    if not cfg["api_key"] and "127.0.0.1" not in cfg["base_url"] and "localhost" not in cfg["base_url"]:
        raise RuntimeError("未配置 LLM_API_KEY，请先在 .env 中填写任意模型配置")

    url = f"{cfg['base_url']}/chat/completions"
    messages = []
    if system_prompt:
        messages.append({"role": "system", "content": system_prompt})
    messages.append({"role": "user", "content": prompt})

    payload: Dict[str, Any] = {
        "model": cfg["model"],
        "messages": messages,
        "temperature": temperature,
        "response_format": {"type": "json_object"},
    }
    headers = {"Content-Type": "application/json"}
    if cfg["api_key"]:
        headers["Authorization"] = f"Bearer {cfg['api_key']}"

    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = json.loads(resp.read().decode("utf-8"))
    content = raw["choices"][0]["message"]["content"].strip()
    if content.startswith("```"):
        content = content.split("\n", 1)[-1].rsplit("```", 1)[0].strip()
    return json.loads(content)
