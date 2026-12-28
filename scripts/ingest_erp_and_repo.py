#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Compute real HS300 ERP / Equity-Bond Yield Spread (100/PE_TTM - CN10Y) + Repo Fixing Rates (FR001/FR007/FDR001/FDR007).

Outputs:
  - meta/hs300_erp_latest.json   (for 长线区 ERP 温度计)
  - meta/repo_rates_latest.json  (for 中线区 短端资金成本锚)
"""
from __future__ import annotations

import json
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
META = ROOT / "meta"
PAUSE_FLAG = META / "_locks" / "PAUSE_ALL"


def _now_iso() -> str:
    return datetime.now(CST).isoformat(timespec="seconds")


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def collect_hs300_erp() -> dict:
    import akshare as ak
    pe_df = ak.stock_index_pe_lg(symbol="沪深300")
    if pe_df is None or pe_df.empty:
        return {"ok": False, "error": "stock_index_pe_lg empty"}

    # Build CN10Y yield map
    bond_df = ak.bond_zh_us_rate(start_date="20150101")
    cn10_map: dict[str, float] = {}
    if bond_df is not None and not bond_df.empty:
        for _, r in bond_df.iterrows():
            ds = str(r.get("日期") or "")[:10]
            val = r.get("中国国债收益率10年")
            if ds and val is not None and str(val) not in ("nan", "NaN", "None", ""):
                try:
                    cn10_map[ds] = float(val)
                except Exception:
                    pass
    bond_dates = sorted(cn10_map.keys())

    def lookup_cn10(d: str) -> float | None:
        if d in cn10_map:
            return cn10_map[d]
        # nearest prior trading day
        lo, hi = 0, len(bond_dates) - 1
        ans = -1
        while lo <= hi:
            mid = (lo + hi) // 2
            if bond_dates[mid] <= d:
                ans = mid
                lo = mid + 1
            else:
                hi = mid - 1
        return cn10_map[bond_dates[ans]] if ans >= 0 else None

    rows = []
    for _, r in pe_df.iterrows():
        ds = str(r.get("日期") or "")[:10]
        try:
            pe_ttm = float(r.get("滚动市盈率"))
            pe_static = float(r.get("静态市盈率")) if r.get("静态市盈率") is not None else None
            idx_val = float(r.get("指数")) if r.get("指数") is not None else None
            pe_eq_ttm = float(r.get("等权滚动市盈率")) if r.get("等权滚动市盈率") is not None else None
        except Exception:
            continue
        if not ds or pe_ttm <= 0 or math.isnan(pe_ttm):
            continue
        cn10 = lookup_cn10(ds)
        if cn10 is None or math.isnan(cn10):
            continue
        ey = 100.0 / pe_ttm
        erp = ey - cn10
        rows.append({
            "d": ds,
            "idx": round(idx_val, 2) if idx_val is not None else None,
            "pe_ttm": round(pe_ttm, 2),
            "pe_static": round(pe_static, 2) if pe_static is not None else None,
            "pe_eq_ttm": round(pe_eq_ttm, 2) if pe_eq_ttm is not None else None,
            "ey_pct": round(ey, 3),
            "cn10y": round(cn10, 4),
            "erp": round(erp, 3),
        })
    rows.sort(key=lambda x: x["d"])
    if not rows:
        return {"ok": False, "error": "no joined ERP rows"}

    erps = [x["erp"] for x in rows]
    last = rows[-1]
    mean = sum(erps) / len(erps)
    var = sum((x - mean) ** 2 for x in erps) / max(1, len(erps))
    std = math.sqrt(var)
    pct_rank = round(sum(1 for x in erps if x <= last["erp"]) / len(erps) * 100.0, 1)

    if pct_rank >= 80:
        zone, zone_level = "高赔率区间（股票相对国债偏便宜）", "low"
    elif pct_rank >= 60:
        zone, zone_level = "中性偏便宜（具备配置价值，非短线买点）", "low"
    elif pct_rank >= 30:
        zone, zone_level = "历史中性区间", "mid"
    else:
        zone, zone_level = "低赔率区间（股票相对国债偏贵）", "high"

    out = {
        "ok": True,
        "updated_at": _now_iso(),
        "date": last["d"],
        "index_close": last["idx"],
        "pe_ttm": last["pe_ttm"],
        "pe_static": last["pe_static"],
        "pe_eq_ttm": last["pe_eq_ttm"],
        "ey_pct": last["ey_pct"],
        "cn10y": last["cn10y"],
        "erp_pct": last["erp"],
        "sample_count": len(rows),
        "sample_start": rows[0]["d"],
        "mean_erp": round(mean, 3),
        "plus1std": round(mean + std, 3),
        "minus1std": round(mean - std, 3),
        "pct_rank": pct_rank,
        "zone": zone,
        "zone_level": zone_level,
        "note": "简化ERP=1/PE_TTM - 10年期国债收益率。仅作1-3年估值赔率温度计，低利率(当前CN10Y低位)会抬高读数，≠短线止跌确认。",
        "series": [{"d": x["d"], "v": x["erp"], "pe": x["pe_ttm"], "y10": x["cn10y"]} for x in rows[-120:]],
    }
    _write_json(META / "hs300_erp_latest.json", out)
    return out


def collect_repo_rates() -> dict:
    import akshare as ak
    end = datetime.now(CST).strftime("%Y%m%d")
    start = (datetime.now(CST) - timedelta(days=45)).strftime("%Y%m%d")
    try:
        df = ak.repo_rate_hist(start_date=start, end_date=end)
    except Exception as e:
        return {"ok": False, "error": str(e)}
    if df is None or df.empty:
        return {"ok": False, "error": "repo_rate_hist empty"}
    items = []
    for _, r in df.iterrows():
        ds = str(r.get("date") or "")[:10]
        if not ds:
            continue
        def _f(col):
            v = r.get(col)
            try:
                fv = float(v)
                return None if math.isnan(fv) else round(fv, 4)
            except Exception:
                return None
        items.append({
            "d": ds,
            "FR001": _f("FR001"),
            "FR007": _f("FR007"),
            "FDR001": _f("FDR001"),
            "FDR007": _f("FDR007"),
        })
    items.sort(key=lambda x: x["d"])
    if not items:
        return {"ok": False, "error": "no valid repo rows"}
    last = items[-1]
    prev = items[-2] if len(items) >= 2 else last
    out = {
        "ok": True,
        "updated_at": _now_iso(),
        "date": last["d"],
        "latest": last,
        "prev": prev,
        "source": "chinamoney(akshare.repo_rate_hist)",
        "note": "银行间回购定盘利率（短端资金真实松紧锚，低于政策利率通常反映流动性偏松）",
        "series": items[-30:],
    }
    _write_json(META / "repo_rates_latest.json", out)
    return out


def main() -> int:
    if PAUSE_FLAG.exists():
        print("PAUSED_ALL active, skipping")
        return 0
    erp = collect_hs300_erp()
    repo = collect_repo_rates()
    print(json.dumps({
        "erp_ok": erp.get("ok"),
        "erp_date": erp.get("date"),
        "erp_pct": erp.get("erp_pct"),
        "pct_rank": erp.get("pct_rank"),
        "sample": erp.get("sample_count"),
        "repo_ok": repo.get("ok"),
        "repo_date": repo.get("date"),
        "repo_latest": repo.get("latest"),
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
