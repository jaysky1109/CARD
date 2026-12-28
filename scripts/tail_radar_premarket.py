#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
尾盘双引擎雷达 · 盘前预热脚本（建议工作日 08:45 运行）
功能：
  1. 从 NAS market.sqlite 只读加载全市场 A 股近 70 个交易日前复权 K 线，
     为每只股票预计算均线和量能底表（sum4/sum9/sum19/sum59、prev_ma5_vol、avg_amt20、close_9d_ago 等）；
  2. 同步整合 fundamentals_latest.json（蓝军排雷标记）与 cninfo_latest.json（近期公告风险词）；
  3. 预计算上证/沪深300/中证1000 及全市场近 20 日均成交额基准；
  4. 输出轻量盘前基准包至 meta/tail_radar_base.json（供 14:30 / 14:45 秒级交叉校验与内存合成）。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List


RISK_KEYWORDS = (
    "减持", "立案", "调查", "警示函", "监管函", "问询函", "退市", "ST",
    "预亏", "首亏", "续亏", "大幅下降", "业绩修正", "违规", "冻结", "查封",
)


def resolve_root() -> Path:
    env = os.environ.get("STOCK_ROOT", "").strip()
    if env:
        return Path(env)
    return Path(__file__).resolve().parent.parent


def load_json_safe(path: Path) -> Any:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def build_ann_risk_map(meta_dir: Path) -> Dict[str, List[str]]:
    raw = load_json_safe(meta_dir / "cninfo_latest.json")
    risks: Dict[str, List[str]] = {}
    items = raw.get("items") or raw.get("announcements") or []
    if isinstance(raw, dict) and not items:
        for v in raw.values():
            if isinstance(v, list):
                items.extend(v)
    for it in items:
        if not isinstance(it, dict):
            continue
        code = str(it.get("code") or it.get("symbol") or "").strip()
        title = str(it.get("title") or it.get("headline") or "").strip()
        if not code or not title:
            continue
        hits = [kw for kw in RISK_KEYWORDS if kw in title]
        if hits:
            risks.setdefault(code, []).append(f"{title[:36]}({','.join(hits[:2])})")
    return risks


def main() -> None:
    t0 = time.time()
    root = resolve_root()
    db_path = root / "db" / "market.sqlite"
    meta_dir = root / "meta"
    out_path = meta_dir / "tail_radar_base.json"

    fund_raw = load_json_safe(meta_dir / "fundamentals_latest.json")
    fund_by_code: Dict[str, Dict[str, Any]] = fund_raw.get("by_code") or {}
    ann_risks = build_ann_risk_map(meta_dir)

    # 只读连接，绝不阻塞 NAS 写入
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=60)
    cur = conn.cursor()

    # 确定历史库最新交易日（以 CN_INDEX 000001 为准）
    idx_dates = [
        r[0]
        for r in cur.execute(
            "SELECT date FROM bars_daily WHERE market='CN_INDEX' AND symbol='000001' ORDER BY date DESC LIMIT 75"
        ).fetchall()
    ]
    if len(idx_dates) < 60:
        raise RuntimeError(f"上证指数历史 K 线不足 60 天（仅 {len(idx_dates)} 天）")

    latest_db_date = idx_dates[0]
    cutoff_date = idx_dates[-1]

    # 1. 大盘指数基准
    indices_base: Dict[str, Dict[str, Any]] = {}
    for sym in ("000001", "000300", "000852", "399006", "000688"):
        rows = cur.execute(
            "SELECT date, close, volume, amount FROM bars_daily "
            "WHERE market='CN_INDEX' AND symbol=? AND date>=? ORDER BY date ASC",
            (sym, cutoff_date),
        ).fetchall()
        if len(rows) >= 60:
            closes = [float(r[1]) for r in rows]
            indices_base[sym] = {
                "last_date": rows[-1][0],
                "last_close": round(closes[-1], 4),
                "prev_close": round(closes[-2], 4),
                "sum19": round(sum(closes[-19:]), 4),
                "sum59": round(sum(closes[-59:]), 4),
                "close_4d_ago": round(closes[-5], 4),
                "close_9d_ago": round(closes[-10], 4),
            }

    # 2. 全市场 A 股基准（按 symbol 走 idx_bars_sym 索引，速度快且不锁库）
    symbols = sorted(fund_by_code.keys())
    stocks_base: Dict[str, Dict[str, Any]] = {}
    daily_mkt_amt: Dict[str, float] = {}

    stmt = (
        "SELECT date, open, high, low, close, volume, amount FROM bars_daily "
        "WHERE symbol=? AND market='CN' AND date>=? ORDER BY date ASC"
    )
    for sym in symbols:
        rows = cur.execute(stmt, (sym, cutoff_date)).fetchall()
        if not rows:
            continue
        for r in rows[-25:]:
            d = r[0]
            daily_mkt_amt[d] = daily_mkt_amt.get(d, 0.0) + float(r[6] or 0.0)

        n = len(rows)
        last = rows[-1]
        closes = [float(r[4] or 0.0) for r in rows]
        vols = [float(r[5] or 0.0) for r in rows]
        amts = [float(r[6] or 0.0) for r in rows]

        bars_60_ok = (n >= 60) and all(c > 0 for c in closes[-60:]) and all(v > 0 for v in vols[-5:])
        f = fund_by_code.get(sym) or {}
        roe = f.get("roe")
        mkt_cap = f.get("mkt_cap_yi")
        blue_ok = (roe is None or float(roe) > 0) and (sym not in ann_risks)

        rec: Dict[str, Any] = {
            "last_date": last[0],
            "last_close": round(closes[-1], 4),
            "last_vol": round(vols[-1], 2),
            "bars_60_ok": bars_60_ok,
            "blue_ok": blue_ok,
            "roe": roe,
            "mkt_cap_yi": mkt_cap,
        }
        if sym in ann_risks:
            rec["ann_risk"] = ann_risks[sym][:2]

        if n >= 60:
            rec["sum4"] = round(sum(closes[-4:]), 4)
            rec["sum9"] = round(sum(closes[-9:]), 4)
            rec["sum19"] = round(sum(closes[-19:]), 4)
            rec["sum59"] = round(sum(closes[-59:]), 4)
            rec["sum4_vol"] = round(sum(vols[-4:]), 2)
            rec["avg_amt20"] = round(sum(amts[-20:]) / 20.0, 2)
            rec["close_9d_ago"] = round(closes[-10], 4)
            # 供休市/盘后回放模式使用（当实时快照日期 == last_date 时，倒推 T-1 基准）
            if n >= 61:
                rec["t1_close"] = round(closes[-2], 4)
                rec["t1_vol"] = round(vols[-2], 2)
                rec["t1_sum4"] = round(sum(closes[-5:-1]), 4)
                rec["t1_sum9"] = round(sum(closes[-10:-1]), 4)
                rec["t1_sum19"] = round(sum(closes[-20:-1]), 4)
                rec["t1_sum59"] = round(sum(closes[-60:-1]), 4)
                rec["t1_sum4_vol"] = round(sum(vols[-5:-1]), 2)
                rec["t1_avg_amt20"] = round(sum(amts[-21:-1]) / 20.0, 2)
                rec["t1_close_9d_ago"] = round(closes[-11], 4)

        stocks_base[sym] = rec

    conn.close()

    # 计算全市场近 20 日均成交额
    sorted_amt_dates = sorted(daily_mkt_amt.keys())[-20:]
    avg_mkt_amt20 = (
        sum(daily_mkt_amt[d] for d in sorted_amt_dates) / len(sorted_amt_dates)
        if sorted_amt_dates
        else 0.0
    )

    payload = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "latest_db_date": latest_db_date,
        "symbol_count": len(stocks_base),
        "avg_mkt_amt20": round(avg_mkt_amt20, 2),
        "indices": indices_base,
        "stocks": stocks_base,
    }

    tmp_path = out_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(out_path)

    print(
        f"[tail_radar_premarket] 完成! 历史库最新日={latest_db_date} | "
        f"标的={len(stocks_base)} | 20日均成交额={avg_mkt_amt20/1e8:.0f}亿 | 耗时={time.time()-t0:.1f}s"
    )


if __name__ == "__main__":
    main()
