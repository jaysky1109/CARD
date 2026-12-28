#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Local Multi-Source Calibration Matrix Aggregator (pure stdlib, 0 network calls, <0.5s).

Summarizes all 11 data domains across NAS 122 into meta/source_calibration_latest.json:
  primary source, backup/calibrator source(s), active source, status, freshness & honest gaps.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import hithink_client as hc

CST = timezone(timedelta(hours=8))
ROOT = hc.ROOT
META = ROOT / "meta"
OUT_FILE = META / "source_calibration_latest.json"


def _now_iso() -> str:
    return datetime.now(CST).isoformat(timespec="seconds")


def _read_json(path: Path, default: Any = None) -> Any:
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default if default is not None else {}


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _days_old(ts_or_date: str | None) -> int | None:
    if not ts_or_date:
        return None
    s = str(ts_or_date)[:10]
    try:
        d = datetime.strptime(s, "%Y-%m-%d").date()
        return (datetime.now(CST).date() - d).days
    except Exception:
        return None


def build_matrix() -> dict:
    ht = _read_json(META / "hithink_status.json") or hc.get_status()
    dual = _read_json(META / "dual_check_latest.json")
    spec = _read_json(META / "ashare_special_latest.json")
    wv = _read_json(META / "watchlist_verify_latest.json")
    fund = _read_json(META / "fundamentals_latest.json")
    cninfo = _read_json(META / "cninfo_latest.json")
    ipo = _read_json(META / "ipo_latest.json")
    lat = _read_json(META / "news_latency_latest.json")
    gi = _read_json(META / "global_indices_latest.json")
    fut = _read_json(META / "futures_latest.json")
    macro = _read_json(META / "macro_latest.json")

    ht_live = ht.get("state") == "live"
    ht_tag = "同花顺官方(在线)" if ht_live else f"同花顺官方({ht.get('label', '待配Key')})"

    api = dual.get("api") or {}
    ext_live = api.get("ext_sources_live") or []
    src_ok = api.get("source_ok") or {}
    db_lag = api.get("db_stale_days")
    bar_status = "dual_calibrated" if len(ext_live) >= 2 and api.get("match_ok", 0) >= 3 else ("degraded" if not api.get("ok") else "single_source")
    bar_note = f"外部在线源: {', '.join(ext_live) or '无'}｜样本对齐 {api.get('match_ok', 0)}/5"
    if db_lag is not None and db_lag > 2:
        bar_note += f"｜提示：本地库滞后 {db_lag} 天"

    lim = spec.get("limit_pools") or {}
    lim_d = lim.get("data") or {}
    lim_cal = lim.get("calibration") or {}

    lhb = spec.get("lhb") or {}
    lhb_d = lhb.get("data") or {}
    lhb_cal = lhb.get("calibration") or {}

    hot = spec.get("hot_stocks") or {}
    hot_d = hot.get("data") or {}
    hot_cal = hot.get("calibration") or {}

    auc = spec.get("auction_calibration") or {}
    val_cal = spec.get("valuation_calibration") or {}
    ipo_cal = spec.get("ipo_calibration") or {}
    news_sync = spec.get("hithink_news_sync") or {}

    macro_items = macro.get("items") or []
    macro_stale = sum(1 for x in macro_items if x.get("check_status") == "stale_warn")
    macro_matched = sum(1 for x in macro_items if x.get("check_status") == "matched")

    gi_items = gi.get("items") or []
    gi_dual = sum(1 for x in gi_items if "+" in str(x.get("source") or ""))
    gi_stale = sum(1 for x in gi_items if (_days_old(x.get("date")) or 0) > 4)

    domains = [
        {
            "id": "ashare_bars",
            "name": "A股日线与实时行情",
            "primary": "BaoStock + 腾讯(gtimg)",
            "backups": ["新浪(sina)", "东财(akshare)", ht_tag],
            "active_count": len(ext_live),
            "status": bar_status,
            "fresh_at": dual.get("at"),
            "data_date": ((api.get("samples") or [{}])[0].get("common_date") if api.get("samples") else None),
            "note": bar_note,
            "eastmoney_throttled": bool(src_ok.get("akshare", 5) < 3),
        },
        {
            "id": "watchlist_quote",
            "name": "自选股跨市场实时校验",
            "primary": "腾讯(gtimg)",
            "backups": ["新浪(hq.sinajs.cn)", "本地 SQLite 自动愈合"],
            "active_count": 2 if wv.get("all_ok") else 1,
            "status": "dual_calibrated" if wv.get("all_ok") else "diff_warn",
            "fresh_at": wv.get("at"),
            "data_date": str(wv.get("at") or "")[:10] or None,
            "note": f"已对齐 {wv.get('aligned_count', 0)}/{wv.get('total', 0)} 只｜自动补齐 {wv.get('healed_count', 0)} 只",
        },
        {
            "id": "limit_pools",
            "name": "涨跌停 / 炸板 / 连板池",
            "primary": ht_tag,
            "backups": ["东财 push2ex (独立域名不限流)", "本地样本广度"],
            "active_count": int(bool(lim.get("primary_ok"))) + int(bool(lim.get("backup_ok"))),
            "status": "dual_calibrated" if lim_cal.get("status") == "matched" else ("diff_warn" if lim_cal.get("status") in ("diff_warn", "date_skew") else ("backup_only" if lim.get("backup_ok") else ("primary_ok" if lim.get("primary_ok") else "pending"))),
            "fresh_at": lim.get("updated_at"),
            "data_date": lim_d.get("trade_date"),
            "note": f"当前源: {lim.get('active_source', '无')}｜涨停 {lim_d.get('zt_count', '--')} / 炸板 {lim_d.get('zb_count', '--')} / 跌停 {lim_d.get('dt_count', '--')} / 最高 {lim_d.get('max_boards', '--')} 板",
        },
        {
            "id": "lhb",
            "name": "龙虎榜",
            "primary": ht_tag,
            "backups": ["东财数据中心 (datacenter-web)"],
            "active_count": int(bool(lhb.get("primary_ok"))) + int(bool(lhb.get("backup_ok"))),
            "status": "dual_calibrated" if lhb_cal.get("status") == "matched" else ("diff_warn" if lhb_cal.get("status") == "diff_warn" else ("backup_only" if lhb.get("backup_ok") else ("primary_ok" if lhb.get("primary_ok") else "pending"))),
            "fresh_at": lhb.get("updated_at"),
            "data_date": lhb_d.get("trade_date"),
            "note": f"当前源: {lhb.get('active_source', '无')}｜上榜 {lhb_d.get('stock_count', '--')} 只（{lhb_d.get('record_count', '--')} 条）",
        },
        {
            "id": "hot_stocks",
            "name": "热股榜与短线情绪",
            "primary": ht_tag,
            "backups": ["东财人气榜 (emappdata)", "微博/抖音热搜"],
            "active_count": int(bool(hot.get("primary_ok"))) + int(bool(hot.get("backup_ok"))),
            "status": "dual_calibrated" if hot_cal.get("status") == "matched" else ("backup_only" if hot.get("backup_ok") else ("primary_ok" if hot.get("primary_ok") else "pending")),
            "fresh_at": hot.get("updated_at"),
            "data_date": str(hot.get("updated_at") or "")[:10] or None,
            "note": f"当前源: {hot.get('active_source', '无')}｜Top {hot_d.get('count', 0)}" + (f"｜跨平台共振 {hot_cal.get('overlap_count', 0)} 只" if hot_cal.get("overlap_count") is not None else ""),
        },
        {
            "id": "auction",
            "name": "集合竞价快照",
            "primary": ht_tag,
            "backups": ["腾讯盘口快照 (qt.gtimg.cn)"],
            "active_count": 2 if auc.get("ok") else 1,
            "status": "dual_calibrated" if auc.get("ok") else "backup_only",
            "fresh_at": auc.get("updated_at"),
            "data_date": str(auc.get("updated_at") or "")[:10] or None,
            "note": f"已校准 {auc.get('matched', 0)}/{auc.get('count', 0)} 只" if auc.get("ok") else "当前使用腾讯开盘价兜底；填入 Key 后自动启用竞价对账",
        },
        {
            "id": "fundamentals",
            "name": "财报指标与估值",
            "primary": "zzshare 全市场快照 + 东财 F10",
            "backups": [ht_tag],
            "active_count": 2 if val_cal.get("ok") else 1,
            "status": "dual_calibrated" if val_cal.get("ok") and not val_cal.get("diff_warns") else ("diff_warn" if val_cal.get("diff_warns") else "primary_ok"),
            "fresh_at": fund.get("updated_at"),
            "data_date": fund.get("val_date"),
            "note": f"估值 {fund.get('val_rows', 0)} 只 / 财报 {fund.get('ind_quarter', '--')} ({fund.get('ind_rows', 0)} 只)" + (f"｜同花顺对账差异告警 {val_cal.get('diff_warns', 0)} 只" if val_cal.get("ok") else ""),
        },
        {
            "id": "announcements",
            "name": "A股公司公告",
            "primary": "巨潮资讯网 (T1 官方免费)",
            "backups": [ht_tag],
            "active_count": 2 if news_sync.get("notice_fetched", 0) > 0 else 1,
            "status": "dual_calibrated" if news_sync.get("notice_fetched", 0) > 0 else "primary_ok",
            "fresh_at": cninfo.get("updated_at"),
            "data_date": str(cninfo.get("updated_at") or "")[:10] or None,
            "note": f"巨潮抓取 {cninfo.get('total_fetched', 0)} 条 / 自选命中 {cninfo.get('watchlist_hits', 0)} 条",
        },
        {
            "id": "ipo",
            "name": "新股打新日历",
            "primary": "东财数据中心",
            "backups": [ht_tag],
            "active_count": 2 if ipo_cal.get("ok") else 1,
            "status": ipo_cal.get("status") if ipo_cal.get("ok") else "primary_ok",
            "fresh_at": ipo.get("updated_at"),
            "data_date": str(ipo.get("updated_at") or "")[:10] or None,
            "note": f"东财 {len(ipo.get('items') or [])} 条｜即将申购 {ipo.get('upcoming_count', 0)} 只",
        },
        {
            "id": "news_flash",
            "name": "盘中快讯与官媒舆情",
            "primary": "金十 + 新浪7x24 + 财联社 + 央视联播",
            "backups": ["中新网/新华/澎湃/环球", ht_tag],
            "active_count": len(lat.get("sources") or {}) + (1 if news_sync.get("flash_fetched", 0) > 0 else 0),
            "status": "dual_calibrated" if len(lat.get("sources") or {}) >= 2 else "single_source",
            "fresh_at": lat.get("updated_at"),
            "data_date": str(lat.get("updated_at") or "")[:10] or None,
            "note": f"快讯延迟监测源 {len(lat.get('sources') or {})} 个" + (f"｜同花顺快讯新增 {news_sync.get('flash_inserted', 0)} 条" if news_sync.get("ok") else ""),
        },
        {
            "id": "global_macro",
            "name": "港美股 / 期货 / 宏观债汇",
            "primary": "腾讯 + 新浪 + AkShare/中债 + SEC 13F",
            "backups": ["中债双表互校（同花顺公开接口不覆盖此域）"],
            "active_count": 2 if gi_items else 1,
            "status": "stale_warn" if macro_stale > 0 or gi_stale > 0 else "dual_calibrated",
            "fresh_at": gi.get("updated_at") or fut.get("updated_at"),
            "data_date": str(macro.get("updated_at") or "")[:10] or None,
            "note": f"外盘双源互校 {gi_dual}/{len(gi_items)}｜宏观已校准 {macro_matched} 项 / 陈旧告警 {macro_stale} 项",
        },
    ]

    summary = {
        "total_domains": len(domains),
        "dual_calibrated": sum(1 for d in domains if d["status"] == "dual_calibrated"),
        "primary_ok": sum(1 for d in domains if d["status"] == "primary_ok"),
        "backup_only": sum(1 for d in domains if d["status"] == "backup_only"),
        "warn_or_degraded": sum(1 for d in domains if d["status"] in ("stale_warn", "diff_warn", "degraded", "date_skew")),
        "hithink_state": ht.get("state"),
        "hithink_label": ht.get("label"),
        "hithink_calls_today": ht.get("calls_today", 0),
        "hithink_soft_cap": ht.get("soft_cap", 300),
    }

    doc = {
        "ok": True,
        "updated_at": _now_iso(),
        "summary": summary,
        "hithink": ht,
        "domains": domains,
    }
    _write_json(OUT_FILE, doc)
    return doc


def main() -> int:
    doc = build_matrix()
    print(json.dumps(doc["summary"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
