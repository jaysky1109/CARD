#!/usr/bin/env python3
"""Fetch & cache A-share F10 actual controller / industry profiles + curated HK/US profiles."""
from __future__ import annotations

import datetime as dt
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path("${STOCK_ROOT:-./data}")
META = ROOT / "meta"
CACHE_PATH = META / "company_profiles_cache.json"
WATCHLIST_PATH = META / "dashboard_watchlist.json"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Referer": "https://emweb.securities.eastmoney.com/",
}

CURATED_HK_US: dict[str, dict] = {
    "HK:03690": {
        "market": "HK", "symbol": "03690", "name": "美团-W",
        "org_name": "美团（Meituan）",
        "actual_controller": "王兴（同股不同权创始团队）", "controller_ratio": None,
        "top_holder": "王兴/腾讯系股东", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M4", "leader_hint": "L1",
        "em_industry": "互联网-本地生活与即时零售", "csrc_industry": "互联网平台",
        "main_business": "外卖、到店酒旅、闪购与即时零售平台服务",
        "source": "curated_hk_us",
    },
    "HK:01810": {
        "market": "HK", "symbol": "01810", "name": "小米集团-W",
        "org_name": "小米集团（Xiaomi Corp.）",
        "actual_controller": "雷军（同股不同权创始团队）", "controller_ratio": None,
        "top_holder": "雷军", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M4", "leader_hint": "L1",
        "em_industry": "消费电子-智能手机IoT与智能汽车", "csrc_industry": "消费电子生态",
        "main_business": "智能手机、IoT生活消费品、互联网服务及智能电动汽车",
        "source": "curated_hk_us",
    },
    "HK:01024": {
        "market": "HK", "symbol": "01024", "name": "快手-W",
        "org_name": "快手科技（Kuaishou Technology）",
        "actual_controller": "宿华/程一笑（创始团队）", "controller_ratio": None,
        "top_holder": "宿华/程一笑/腾讯", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M4", "leader_hint": "L2",
        "em_industry": "互联网-短视频直播与电商", "csrc_industry": "互联网平台",
        "main_business": "短视频内容社区、在线营销、直播与电商平台",
        "source": "curated_hk_us",
    },
    "US:TCOM": {
        "market": "US", "symbol": "TCOM", "name": "携程",
        "org_name": "Trip.com Group Limited",
        "actual_controller": "梁建章等管理层（股权分散大型OTA平台）", "controller_ratio": None,
        "top_holder": "百度等机构股东", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M4", "leader_hint": "L1",
        "em_industry": "互联网-在线旅游OTA", "csrc_industry": "在线旅游服务",
        "main_business": "住宿预订、交通票务、旅游度假及商旅管理",
        "source": "curated_hk_us",
    },
    "US:BABA": {
        "market": "US", "symbol": "BABA", "name": "阿里巴巴",
        "org_name": "Alibaba Group Holding Limited",
        "actual_controller": "无单一实控人（国际机构与创始合伙人治理）", "controller_ratio": None,
        "top_holder": "软银/国际长线机构", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M4", "leader_hint": "L1",
        "em_industry": "互联网-综合电商与云计算", "csrc_industry": "互联网平台",
        "main_business": "淘宝天猫国内电商、阿里云AI云计算、国际数字商业与菜鸟物流",
        "source": "curated_hk_us",
    },
    "US:PDD": {
        "market": "US", "symbol": "PDD", "name": "拼多多",
        "org_name": "PDD Holdings Inc.",
        "actual_controller": "黄峥（创始团队关联方）", "controller_ratio": None,
        "top_holder": "黄峥/腾讯", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M4", "leader_hint": "L1",
        "em_industry": "互联网-性价比电商与跨境电商", "csrc_industry": "互联网平台",
        "main_business": "拼多多国内电商平台与Temu跨境电商业务",
        "source": "curated_hk_us",
    },
    "US:NVDA": {
        "market": "US", "symbol": "NVDA", "name": "英伟达",
        "org_name": "NVIDIA Corporation",
        "actual_controller": "无单一实控人（全球机构持股·黄仁勋管理）", "controller_ratio": None,
        "top_holder": "先锋领航/贝莱德等机构", "top_holder_ratio": None,
        "ownership_hint": "T3", "model_hint": "M2", "leader_hint": "L1",
        "em_industry": "半导体-AI算力GPU芯片", "csrc_industry": "半导体芯片",
        "main_business": "数据中心AI算力GPU、CUDA生态、网络互连与图形处理器",
        "source": "curated_hk_us",
    },
}


def _cn_prefix(sym: str) -> str:
    s = sym.strip().upper()
    if s.startswith("6"):
        return "SH"
    if s.startswith(("0", "3")):
        return "SZ"
    if s.startswith(("4", "8", "9")):
        return "BJ"
    return "SH"


def _fetch_json(url: str, timeout: int = 8) -> dict:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))


def fetch_cn_f10_profile(sym: str, name: str = "", timeout: int = 8) -> dict:
    s = sym.strip().upper()
    prefix = _cn_prefix(s)
    em_code = f"{prefix}{s}"
    out: dict = {
        "market": "CN",
        "symbol": s,
        "name": name or s,
        "em_code": em_code,
        "actual_controller": "",
        "controller_ratio": None,
        "top_holder": "",
        "top_holder_ratio": None,
        "org_name": "",
        "em_industry": "",
        "csrc_industry": "",
        "security_type": "",
        "main_business": "",
        "source": "eastmoney_f10",
        "fetched_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    errors: list[str] = []
    try:
        sh = _fetch_json(f"https://emweb.securities.eastmoney.com/PC_HSF10/ShareholderResearch/PageAjax?code={em_code}", timeout=timeout)
        sjkzr = sh.get("sjkzr") or []
        if isinstance(sjkzr, list) and sjkzr and isinstance(sjkzr[0], dict):
            out["actual_controller"] = str(sjkzr[0].get("HOLDER_NAME") or "").strip()
            out["controller_ratio"] = sjkzr[0].get("HOLD_RATIO")
        sdgd = sh.get("sdgd") or []
        if not sdgd:
            sdgd = sh.get("sdltgd") or []
        if isinstance(sdgd, list) and sdgd and isinstance(sdgd[0], dict):
            out["top_holder"] = str(sdgd[0].get("HOLDER_NAME") or "").strip()
            out["top_holder_ratio"] = sdgd[0].get("HOLD_NUM_RATIO")
    except Exception as e:
        errors.append(f"sh:{e}")

    try:
        sv = _fetch_json(f"https://emweb.securities.eastmoney.com/PC_HSF10/CompanySurvey/PageAjax?code={em_code}", timeout=timeout)
        jbzl = sv.get("jbzl") or []
        row = jbzl[0] if (isinstance(jbzl, list) and jbzl and isinstance(jbzl[0], dict)) else (jbzl if isinstance(jbzl, dict) else {})
        if row:
            out["name"] = out["name"] or str(row.get("SECURITY_NAME_ABBR") or s)
            out["org_name"] = str(row.get("ORG_NAME") or "").strip()
            out["em_industry"] = str(row.get("EM2016") or "").strip()
            out["csrc_industry"] = str(row.get("INDUSTRYCSRC1") or "").strip()
            out["security_type"] = str(row.get("SECURITY_TYPE") or "").strip()
            out["main_business"] = str(row.get("MAIN_BUSINESS") or "").strip()
    except Exception as e:
        errors.append(f"sv:{e}")

    if errors:
        out["errors"] = errors
        if not out["actual_controller"] and not out["em_industry"]:
            out["source"] = "fetch_failed"
    return out


def _atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def main() -> int:
    existing = {}
    if CACHE_PATH.exists():
        try:
            existing = json.loads(CACHE_PATH.read_text(encoding="utf-8")).get("by_key") or {}
        except Exception:
            existing = {}

    targets: list[tuple[str, str, str]] = []
    if WATCHLIST_PATH.exists():
        wl = json.loads(WATCHLIST_PATH.read_text(encoding="utf-8"))
        for it in (wl.get("items") or []):
            m = str(it.get("market") or "CN").upper()
            s = str(it.get("symbol") or "").strip().upper()
            nm = str(it.get("name") or s)
            if s:
                targets.append((m, s, nm))

    for arg in sys.argv[1:]:
        if ":" in arg:
            m, s = arg.split(":", 1)
            targets.append((m.strip().upper(), s.strip().upper(), s.strip().upper()))
        else:
            targets.append(("CN", arg.strip().upper(), arg.strip().upper()))

    seen = set()
    by_key = dict(existing)
    now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    for m, s, nm in targets:
        k = f"{m}:{s}"
        if k in seen:
            continue
        seen.add(k)
        if m == "CN":
            rec = fetch_cn_f10_profile(s, nm)
            if rec.get("source") == "fetch_failed" and k in existing:
                print(f"[KEEP] {k} {nm}: fetch failed, kept previous cache ({rec.get('errors')})")
            else:
                by_key[k] = rec
                print(f"[OK]   {k} {nm} | 实控人={rec.get('actual_controller') or '--'} | 一大={rec.get('top_holder') or '--'} ({rec.get('top_holder_ratio')}) | 行业={rec.get('em_industry') or '--'}")
        elif k in CURATED_HK_US:
            rec = dict(CURATED_HK_US[k])
            rec["fetched_at"] = now_str
            by_key[k] = rec
            print(f"[CUR]  {k} {nm} | 实控人={rec.get('actual_controller')} | 行业={rec.get('em_industry')}")
        else:
            by_key[k] = {
                "market": m, "symbol": s, "name": nm,
                "actual_controller": "", "top_holder": "",
                "em_industry": "", "source": "rule_fallback",
                "fetched_at": now_str,
            }
            print(f"[FB]   {k} {nm} | rule_fallback")

    payload = {"updated_at": now_str, "by_key": by_key}
    _atomic_write_json(CACHE_PATH, payload)
    print(f"SAVED {len(by_key)} profiles -> {CACHE_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
