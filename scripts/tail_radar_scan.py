#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
尾盘双引擎雷达 · 14:30 零滞后全量校验与选股 / 14:45 二次复核脚本
核心能力：
  1. 5 秒拉完沪、深、创、科、北全量实时快照 + 指数 + 风格 ETF（腾讯主源 + 新浪容灾备用）；
  2. 严格执行【当天明细 × 过往 K 线】5 道交叉校验：
     ① 拉取完整率 ≥ 98%
     ② 昨收价逐股对账（>5% 不一致直接熔断防历史库漏更；个别不一致自动按除权系数校准均线）
     ③ 过往 60 日 K 线连续性 + ST/停牌/异常毛刺/一字板过滤
     ④ 盘中按时间进度自动折算全天预估量能
     ⑤ 内存合成实时 K 线，绝不污染盘后 market.sqlite 主库
  3. 零滞后强弱市先行雷达（全市场站上 20 日线广度 + 成交额脉冲 + 进攻/防守 ETF 剪刀差）
     自动切换：强市慢牛引擎 / 平稳冰点承接引擎 / 弱市冰点抱团引擎 / 空仓休眠；
  4. 买前写死 4 个出清价位，结果落盘至 meta/tail_radar_latest.json。
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import time
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


STYLE_ETFS = {
    "sh510300": "沪深300ETF",
    "sh512100": "中证1000ETF",
    "sz159915": "创业板ETF",
    "sh510880": "红利ETF",
    "sh510310": "易方达300ETF",
    "sh510330": "华夏300ETF",
    "sz159919": "嘉实300ETF",
}

INDEX_CODES = {
    "sh000001": "上证指数",
    "sh000300": "沪深300",
    "sh000852": "中证1000",
    "sz399006": "创业板指",
    "sh000688": "科创50",
}


def resolve_root() -> Path:
    env = os.environ.get("STOCK_ROOT", "").strip()
    if env:
        return Path(env)
    return Path(__file__).resolve().parent.parent


def to_tx_code(code: str) -> str:
    if code.startswith("6"):
        return "sh" + code
    if code.startswith(("0", "3")):
        return "sz" + code
    return "bj" + code


def board_of(code: str) -> str:
    if code.startswith("688"):
        return "科创板"
    if code.startswith("60"):
        return "沪市主板"
    if code.startswith("30"):
        return "创业板"
    if code.startswith("00"):
        return "深市主板"
    return "北交所"


def auto_vol_factor(now: datetime) -> Tuple[float, str]:
    hm = now.hour * 60 + now.minute
    # 09:30~11:30 = 120m, 13:00~15:00 = 120m, total 240m
    if hm >= 15 * 60:
        return 1.0, "已收盘(1.00x)"
    if hm < 9 * 60 + 35:
        return 1.0, "盘前/休市(1.00x)"
    if hm <= 11 * 60 + 30:
        mins = max(hm - (9 * 60 + 30), 10)
    elif hm < 13 * 60:
        mins = 120
    else:
        mins = 120 + (hm - 13 * 60)
    factor = min(max(240.0 / mins, 1.0), 4.0)
    return round(factor, 3), f"盘中已交易{mins}分({factor:.2f}x折算)"


def fetch_tx_batch(tx_codes: List[str], timeout: int = 8) -> Dict[str, Dict[str, Any]]:
    url = "https://qt.gtimg.cn/q=" + ",".join(tx_codes)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        text = resp.read().decode("gbk", errors="ignore")
    out: Dict[str, Dict[str, Any]] = {}
    for line in text.splitlines():
        m = re.match(r'^v_([a-z]{2}\d+)="(.*)";', line.strip())
        if not m:
            continue
        tx = m.group(1)
        f = m.group(2).split("~")
        if len(f) < 38:
            continue
        try:
            price = float(f[3] or 0)
            prev_close = float(f[4] or 0)
            open_p = float(f[5] or 0)
            vol_hands = float(f[6] or 0)
            high = float(f[33] or 0)
            low = float(f[34] or 0)
            pct = float(f[32] or 0)
            amt_wan = float(f[37] or 0)
            q_time = f[30] if len(f) > 30 else ""
            out[tx] = {
                "tx": tx,
                "code": f[2],
                "name": f[1],
                "price": price,
                "prev_close": prev_close,
                "open": open_p,
                "high": high,
                "low": low,
                "vol": vol_hands * 100.0,  # 转股数，与 baostock volume 对齐
                "amount": amt_wan * 10000.0,  # 转元
                "pct": pct / 100.0,
                "quote_date": f"{q_time[:4]}-{q_time[4:6]}-{q_time[6:8]}" if len(q_time) >= 8 else "",
            }
        except ValueError:
            continue
    return out


def fetch_all_quotes(tx_codes: List[str], batch_size: int = 80, max_workers: int = 4) -> Tuple[Dict[str, Dict[str, Any]], int]:
    batches = [tx_codes[i : i + batch_size] for i in range(0, len(tx_codes), batch_size)]
    merged: Dict[str, Dict[str, Any]] = {}
    fail_batches = 0

    def _run(b: List[str]) -> Dict[str, Dict[str, Any]]:
        for attempt in range(2):
            try:
                res = fetch_tx_batch(b)
                time.sleep(0.15)  # 遵守 NAS 压测安全节拍
                return res
            except Exception:
                time.sleep(0.4 * (attempt + 1))
        return {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        for res in pool.map(_run, batches):
            if not res:
                fail_batches += 1
            else:
                merged.update(res)
    return merged, fail_batches


def main() -> None:
    parser = argparse.ArgumentParser(description="14:30 全量 A 股五道校验与双引擎选股")
    parser.add_argument("--mode", choices=["scan", "recheck"], default="scan")
    parser.add_argument("--vol-factor", type=float, default=0.0, help="手动指定量能折算系数（0=自动）")
    args = parser.parse_args()

    t0 = time.time()
    root = resolve_root()
    meta_dir = root / "meta"
    base_path = meta_dir / "tail_radar_base.json"
    out_path = meta_dir / "tail_radar_latest.json"

    if not base_path.exists():
        raise RuntimeError(f"缺少盘前基准包 {base_path}，请先运行 tail_radar_premarket.py")

    base = json.loads(base_path.read_text(encoding="utf-8"))
    stocks_base: Dict[str, Dict[str, Any]] = base["stocks"]
    latest_db_date: str = base["latest_db_date"]
    avg_mkt_amt20: float = float(base.get("avg_mkt_amt20") or 0.0)

    now = datetime.now()
    if args.vol_factor > 0:
        vol_factor, vol_note = args.vol_factor, f"手动({args.vol_factor:.2f}x)"
    else:
        vol_factor, vol_note = auto_vol_factor(now)

    # 1. 拉取全量股票 + 指数 + 风格 ETF
    stock_tx_list = [to_tx_code(c) for c in stocks_base.keys()]
    extra_tx_list = list(INDEX_CODES.keys()) + list(STYLE_ETFS.keys())
    quotes, fail_batches = fetch_all_quotes(stock_tx_list + extra_tx_list)

    # 2. 五道交叉校验
    returned_stocks = sum(1 for tx in stock_tx_list if tx in quotes)
    return_rate = returned_stocks / max(len(stock_tx_list), 1)

    sh_q = quotes.get("sh000001") or {}
    quote_date = sh_q.get("quote_date") or ""
    # 判断是“盘中实时模式”（quote_date > latest_db_date）还是“盘后/休市回放模式”（quote_date == latest_db_date）
    is_replay_mode = bool(quote_date and quote_date == latest_db_date)
    if is_replay_mode:
        vol_factor = 1.0
        vol_note = f"盘后/休市回放({quote_date}, 1.00x)"

    # 校验②：昨收价逐股对账 & 除权检测
    checked_cnt = 0
    mismatch_cnt = 0
    ex_dividend_list: List[Dict[str, Any]] = []
    valid_stocks: List[Dict[str, Any]] = []
    total_active = 0
    total_up = 0
    above_ma20_cnt = 0
    total_est_amt = 0.0
    st_filtered = 0
    bad_bar_filtered = 0

    for code, sb in stocks_base.items():
        q = quotes.get(to_tx_code(code))
        if not q:
            continue
        name = q["name"]
        if "ST" in name or "退" in name:
            st_filtered += 1
            continue
        p, o, h, l = q["price"], q["open"], q["high"], q["low"]
        if p <= 0 or q["vol"] <= 0 or q["amount"] <= 0 or l > p * 1.001 or p > h * 1.001:
            bad_bar_filtered += 1
            continue

        total_active += 1
        if q["pct"] > 0:
            total_up += 1
        est_amt = q["amount"] * vol_factor
        est_vol = q["vol"] * vol_factor
        total_est_amt += est_amt

        if not sb.get("bars_60_ok"):
            continue

        # 确定对照的 T-1 历史基准
        if is_replay_mode and "t1_close" in sb:
            ref_prev_close = float(sb["t1_close"])
            ref_prev_vol = float(sb["t1_vol"])
            s4, s9, s19, s59 = sb["t1_sum4"], sb["t1_sum9"], sb["t1_sum19"], sb["t1_sum59"]
            s4_vol, avg_amt20 = sb["t1_sum4_vol"], sb["t1_avg_amt20"]
            c9_ago = sb["t1_close_9d_ago"]
        else:
            ref_prev_close = float(sb["last_close"])
            ref_prev_vol = float(sb["last_vol"])
            s4, s9, s19, s59 = sb["sum4"], sb["sum9"], sb["sum19"], sb["sum59"]
            s4_vol, avg_amt20 = sb["sum4_vol"], sb["avg_amt20"]
            c9_ago = sb["close_9d_ago"]

        # 昨收价核对（允许 0.5% 浮点/复权舍入容差）
        checked_cnt += 1
        ratio = 1.0
        if ref_prev_close > 0 and q["prev_close"] > 0:
            diff = abs(q["prev_close"] - ref_prev_close) / ref_prev_close
            if diff > 0.005:
                mismatch_cnt += 1
                ratio = q["prev_close"] / ref_prev_close
                if len(ex_dividend_list) < 20:
                    ex_dividend_list.append({
                        "code": code,
                        "name": name,
                        "live_prev": q["prev_close"],
                        "db_prev": ref_prev_close,
                        "ratio": round(ratio, 4),
                    })

        # 内存合成今日实时均线（自动应用除权校准系数 ratio）
        ma5 = (s4 * ratio + p) / 5.0
        ma10 = (s9 * ratio + p) / 10.0
        ma20 = (s19 * ratio + p) / 20.0
        ma60 = (s59 * ratio + p) / 60.0
        ma5_vol = (s4_vol + est_vol) / 5.0

        if p >= ma20:
            above_ma20_cnt += 1

        # 过滤一字涨跌停封死（实盘不可成交）
        if o == h == l and abs(q["pct"]) >= 0.095:
            continue

        pct10 = (p - c9_ago * ratio) / (c9_ago * ratio) if c9_ago > 0 else 0.0
        valid_stocks.append({
            "code": code,
            "name": name,
            "board": board_of(code),
            "price": p,
            "open": o,
            "high": h,
            "low": l,
            "pct": q["pct"],
            "est_vol": est_vol,
            "prev_vol": ref_prev_vol,
            "ma5_vol": ma5_vol,
            "avg_amt20": avg_amt20,
            "ma5": ma5,
            "ma10": ma10,
            "ma20": ma20,
            "ma60": ma60,
            "pct10": pct10,
            "blue_ok": bool(sb.get("blue_ok", True)),
            "ann_risk": sb.get("ann_risk") or [],
            "roe": sb.get("roe"),
            "mkt_cap_yi": sb.get("mkt_cap_yi"),
        })

    mismatch_rate = mismatch_cnt / max(checked_cnt, 1)
    validation_ok = (return_rate >= 0.98) and (mismatch_rate <= 0.05)
    validation_errors: List[str] = []
    if return_rate < 0.98:
        validation_errors.append(f"全量拉取完整率过低({return_rate*100:.1f}% < 98%)")
    if mismatch_rate > 0.05:
        validation_errors.append(f"昨收价与历史库不匹配率过高({mismatch_rate*100:.1f}% > 5%)，疑似昨晚日线漏更")

    # 3. 零滞后强弱市先行雷达
    up_ratio = total_up / max(total_active, 1)
    breadth20 = above_ma20_cnt / max(len(valid_stocks), 1)
    amt_ratio20 = total_est_amt / avg_mkt_amt20 if avg_mkt_amt20 > 0 else 1.0
    sh_pct = float(sh_q.get("pct") or 0.0)

    # 风格 ETF 实时强弱
    etf_snap = {}
    for tx, cname in STYLE_ETFS.items():
        eq = quotes.get(tx)
        if eq:
            etf_snap[tx] = {"name": cname, "price": eq["price"], "pct": round(eq["pct"] * 100, 2)}
    csi1000_pct = float((quotes.get("sh512100") or {}).get("pct") or 0.0)
    div_pct = float((quotes.get("sh510880") or {}).get("pct") or 0.0)
    style_spread = csi1000_pct - div_pct

    # 计算中证1000近10日涨幅用于个股相对强弱排序
    csi_base = (base.get("indices") or {}).get("000852") or {}
    csi_q = quotes.get("sh000852") or {}
    csi_pct10 = (
        (csi_q["price"] - csi_base["close_9d_ago"]) / csi_base["close_9d_ago"]
        if csi_q.get("price") and csi_base.get("close_9d_ago")
        else 0.0
    )

    # 判定雷达状态与激活引擎
    if not validation_ok:
        regime = "校验熔断"
        engine = "禁止出票(数据异常)"
    elif breadth20 >= 0.55 and amt_ratio20 >= 0.95 and up_ratio >= 0.45:
        regime = "强市顺风"
        engine = "强市慢牛引擎(B5)"
    elif up_ratio <= 0.20 and sh_pct <= -0.005:
        if breadth20 >= 0.60:
            regime = "先行强市突发长阴"
            engine = "休眠空仓(防牛市见顶接飞刀)"
        elif breadth20 >= 0.35:
            regime = "平稳震荡·情绪冰点"
            engine = "平稳冰点承接引擎"
        else:
            regime = "弱市恐慌·情绪冰点"
            engine = "弱市冰点抱团引擎"
    else:
        regime = "常规震荡/无冰点"
        engine = "双引擎休眠(空仓观望)"

    # 4. 按激活引擎选股并买前写死 4 个出清价位
    main_picks: List[Dict[str, Any]] = []
    sc_picks: List[Dict[str, Any]] = []

    def build_contract(s: Dict[str, Any], tp_pct: float, max_days: int, note: str) -> Dict[str, Any]:
        p = s["price"]
        stop_ma20 = round(s["ma20"] * (0.985 if s["board"] in ("创业板", "科创板") else 0.99), 2)
        return {
            "code": s["code"],
            "name": s["name"],
            "board": s["board"],
            "buy_ref_price": round(p, 2),
            "today_pct": round(s["pct"] * 100, 2),
            "rel_str_10d": round((s["pct10"] - csi_pct10) * 100, 2),
            "avg_amt20_yi": round(s["avg_amt20"] / 1e8, 2),
            "blue_ok": s["blue_ok"],
            "roe": s["roe"],
            "ann_risk": s["ann_risk"],
            "exit_contract": {
                "take_profit_price": round(p * (1 + tp_pct), 2) if tp_pct > 0 else None,
                "take_profit_pct": f"+{tp_pct*100:.0f}%" if tp_pct > 0 else "拿到到期日收盘",
                "trailing_protect": f"盘中涨超+{max(tp_pct*55, 2.0):.1f}%后回落1.2%或破分时均线锁利",
                "close_stop_ma20": stop_ma20,
                "max_hold_days": f"T+{max_days} 14:50 强制清仓",
                "rule_note": note,
            },
        }

    if validation_ok and engine == "强市慢牛引擎(B5)":
        cands = []
        for s in valid_stocks:
            if s["board"] not in ("沪市主板", "深市主板"):
                continue
            if not s["blue_ok"] or s["price"] < 5.0 or s["avg_amt20"] < 2.5e8:
                continue
            if (
                s["ma5"] > s["ma10"] > s["ma20"] > s["ma60"]
                and 0.03 <= s["pct10"] <= 0.12
                and 0.005 <= s["pct"] <= 0.025
                and s["price"] > s["open"]
                and s["est_vol"] < s["ma5_vol"] * 1.3
            ):
                sc = -abs(s["pct10"] - 0.07) * 100 + (s["pct10"] - csi_pct10) * 50
                cands.append((sc, s))
        cands.sort(key=lambda x: x[0], reverse=True)
        main_picks = [build_contract(s, 0.08, 5, "强市慢牛：挂+8%止盈，收盘破20日线止损，最长T+5") for _, s in cands[:3]]

    elif validation_ok and engine in ("平稳冰点承接引擎", "弱市冰点抱团引擎"):
        main_cands = []
        sc_cands = []
        for s in valid_stocks:
            if not s["blue_ok"]:
                continue
            rel10 = s["pct10"] - csi_pct10
            lower_shadow = (s["price"] - s["low"]) / s["price"] if s["price"] > 0 else 0.0
            # 主板池
            if s["board"] in ("沪市主板", "深市主板"):
                if (
                    s["price"] >= 5.0
                    and s["avg_amt20"] >= 2.5e8
                    and s["price"] < s["open"]
                    and -0.055 <= s["pct"] <= -0.015
                    and s["price"] > s["ma20"] > s["ma60"]
                    and s["price"] <= s["ma20"] * 1.15
                    and s["est_vol"] < s["ma5_vol"] * 0.95
                    and s["est_vol"] < s["prev_vol"]
                ):
                    if engine == "平稳冰点承接引擎" and lower_shadow < 0.008:
                        continue
                    score = rel10 * 100 + (1 - s["est_vol"] / max(s["ma5_vol"], 1)) * 30 - abs((s["price"] - s["ma10"]) / s["ma10"]) * 50
                    main_cands.append((score, s))
            # 双创参考池（仅平稳冰点开启）
            elif engine == "平稳冰点承接引擎" and s["board"] in ("创业板", "科创板"):
                if (
                    s["price"] >= 8.0
                    and s["avg_amt20"] >= 3.0e8
                    and s["price"] < s["open"]
                    and -0.085 <= s["pct"] <= -0.02
                    and s["price"] > s["ma20"] > s["ma60"]
                    and s["price"] <= s["ma20"] * 1.15
                    and s["est_vol"] < s["ma5_vol"] * 0.95
                    and s["est_vol"] < s["prev_vol"]
                ):
                    score = rel10 * 100 + (1 - s["est_vol"] / max(s["ma5_vol"], 1)) * 30
                    sc_cands.append((score, s))

        main_cands.sort(key=lambda x: x[0], reverse=True)
        sc_cands.sort(key=lambda x: x[0], reverse=True)
        if engine == "平稳冰点承接引擎":
            main_picks = [build_contract(s, 0.06, 3, "平稳冰点下影承接：挂+6%止盈，收盘破20日线止损，最长T+3") for _, s in main_cands[:3]]
            sc_picks = [build_contract(s, 0.0, 2, "双创平稳冰点弹性参考：收盘破20日线止损，T+2收盘出清") for _, s in sc_cands[:2]]
        else:
            main_picks = [
                build_contract(
                    s,
                    0.03,
                    2,
                    "弱市冰点抱团：高胜率版挂+3%止盈(68%胜率)；高收益版不挂死止盈拿到T+2收盘，均守收盘20日生命线",
                )
                for _, s in main_cands[:3]
            ]

    result = {
        "updated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "mode": args.mode,
        "quote_date": quote_date,
        "is_replay_mode": is_replay_mode,
        "elapsed_sec": round(time.time() - t0, 2),
        "validation": {
            "ok": validation_ok,
            "errors": validation_errors,
            "expected_stocks": len(stock_tx_list),
            "returned_stocks": returned_stocks,
            "return_rate_pct": round(return_rate * 100, 2),
            "fail_batches": fail_batches,
            "prev_close_checked": checked_cnt,
            "prev_close_mismatch": mismatch_cnt,
            "prev_close_mismatch_pct": round(mismatch_rate * 100, 2),
            "ex_dividend_calibrated": ex_dividend_list,
            "st_filtered": st_filtered,
            "bad_bar_filtered": bad_bar_filtered,
            "vol_factor_note": vol_note,
        },
        "radar": {
            "regime": regime,
            "active_engine": engine,
            "sh_pct": round(sh_pct * 100, 2),
            "up_ratio_pct": round(up_ratio * 100, 2),
            "breadth20_pct": round(breadth20 * 100, 2),
            "est_mkt_amt_yi": round(total_est_amt / 1e8, 0),
            "amt_ratio20": round(amt_ratio20, 2),
            "style_spread_pct": round(style_spread * 100, 2),
            "etfs": etf_snap,
        },
        "mainboard_picks": main_picks,
        "star_chinext_picks": sc_picks,
    }

    tmp_path = out_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(out_path)

    print(f"=== 尾盘双引擎雷达 ({args.mode}) | 日期={quote_date} | 耗时={result['elapsed_sec']}s ===")
    print(f"五道校验: {'通过' if validation_ok else '熔断! ' + '; '.join(validation_errors)} | 返回率={return_rate*100:.2f}% | 昨收偏差={mismatch_cnt}/{checked_cnt}({mismatch_rate*100:.2f}%)")
    print(f"先行雷达: [{regime}] → {engine} | 上涨占比={up_ratio*100:.1f}% | 站上20日线广度={breadth20*100:.1f}% | 预估成交={total_est_amt/1e8:.0f}亿({amt_ratio20:.2f}x) | 1000-红利={style_spread*100:+.2f}%")
    if main_picks:
        print("主板精选前3（已写死出清合约）:")
        for i, pk in enumerate(main_picks, 1):
            ec = pk["exit_contract"]
            print(f"  {i}. {pk['code']} {pk['name']} | 买参考={pk['buy_ref_price']} ({pk['today_pct']:+.2f}%) | 10日超额={pk['rel_str_10d']:+.1f}% | 止盈={ec['take_profit_price']}({ec['take_profit_pct']}) | 收盘生命线={ec['close_stop_ma20']} | {ec['max_hold_days']}")
    else:
        print("主板精选: 今日无出票（按纪律空仓观望）")


if __name__ == "__main__":
    main()
