#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Lightweight real-time collector for the 3-layer market health check system.

Collects (pure Python 3 stdlib, zero API keys, Sina Finance public endpoints):
  1. IF (CSI 300 Index Futures) basis & annualized basis rate across 4 active contracts
  2. 510300 (300ETF) Option PCR (volume PCR & open-interest PCR strictly separated,
     verified underlying == "510300" so 500ETF/50ETF contracts never mix in)
  3. Real-time offshore/onshore RMB FX (USDCNH / USDCNY)

Outputs:
  - meta/three_layer_latest.json
  - meta/three_layer_pcr_hist.json (rolling 60 trading days)

Respects STOCK_ROOT, meta/_locks/PAUSE_ALL, and 60s SIGALRM timeout (where supported).
"""
from __future__ import annotations

import json
import os
import re
import signal
import sys
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
META = ROOT / "meta"
OUT_FILE = META / "three_layer_latest.json"
PCR_HIST_FILE = META / "three_layer_pcr_hist.json"
PAUSE_FLAG = META / "_locks" / "PAUSE_ALL"

SINA_HEADERS = {
    "Referer": "https://finance.sina.com.cn",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}
LINE_RE = re.compile(r'var hq_str_([^=]+)="([^"]*)";')


def _alarm_handler(signum, frame):
    raise TimeoutError("ingest_three_layer exceeded 60s timeout")


def _now_iso() -> str:
    return datetime.now(CST).isoformat(timespec="seconds")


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


def _http_get_text(url: str, encoding: str = "gbk", timeout: float = 8.0) -> str:
    req = urllib.request.Request(url, headers=SINA_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode(encoding, errors="ignore")


def _f(val, default: float | None = None) -> float | None:
    try:
        if val is None or str(val).strip() == "":
            return default
        return float(val)
    except Exception:
        return default


def _third_friday(year: int, month: int) -> date:
    first = date(year, month, 1)
    # Monday=0 .. Friday=4 .. Sunday=6
    offset = (4 - first.weekday()) % 7
    return first + timedelta(days=offset + 14)


def _add_months(year: int, month: int, delta: int) -> tuple[int, int]:
    total = year * 12 + (month - 1) + delta
    return total // 12, (total % 12) + 1


def _active_if_contracts(ref_date: date) -> list[tuple[str, date]]:
    """Return CFFEX 4 active IF contracts: current month, next month, next two quarter months."""
    y, m = ref_date.year, ref_date.month
    if ref_date > _third_friday(y, m):
        y, m = _add_months(y, m, 1)
    chosen: list[tuple[int, int]] = []
    chosen.append((y, m))
    ny, nm = _add_months(y, m, 1)
    chosen.append((ny, nm))
    # Scan forward for the next 2 quarterly months (3, 6, 9, 12) not already in chosen
    sy, sm = _add_months(ny, nm, 1)
    while len(chosen) < 4:
        if sm in (3, 6, 9, 12) and (sy, sm) not in chosen:
            chosen.append((sy, sm))
        sy, sm = _add_months(sy, sm, 1)
    out = []
    for cy, cm in chosen:
        code = f"IF{cy % 100:02d}{cm:02d}"
        out.append((code, _third_friday(cy, cm)))
    return out


def collect_if_basis() -> dict:
    today = datetime.now(CST).date()
    contract_specs = _active_if_contracts(today)
    expiry_map = {code: exp for code, exp in contract_specs}
    query_codes = [f"CFF_RE_{code}" for code, _ in contract_specs] + ["sh000300"]
    url = "https://hq.sinajs.cn/list=" + ",".join(query_codes)
    text = _http_get_text(url, encoding="gbk", timeout=8.0)

    spot_price: float | None = None
    spot_date = today.isoformat()
    raw_contracts = []

    for m in LINE_RE.finditer(text):
        key, body = m.group(1).strip(), m.group(2)
        if not body:
            continue
        parts = body.split(",")
        if key == "sh000300":
            if len(parts) > 30:
                p_now = _f(parts[3], 0.0) or 0.0
                p_prev = _f(parts[2], 0.0) or 0.0
                spot_price = p_now if p_now > 0 else (p_prev if p_prev > 0 else None)
                if len(parts[30]) >= 10:
                    spot_date = parts[30][:10]
        elif key.startswith("CFF_RE_IF"):
            code = key.replace("CFF_RE_", "")
            if len(parts) < 38:
                continue
            fut_price = _f(parts[3], 0.0) or 0.0
            if fut_price <= 0:
                fut_price = _f(parts[14], 0.0) or 0.0
            if fut_price <= 0:
                continue
            vol = int(_f(parts[4], 0.0) or 0)
            oi = int(_f(parts[6], 0.0) or 0)
            q_date_s = parts[36][:10] if len(parts[36]) >= 10 else today.isoformat()
            q_time_s = parts[37][:8] if len(parts[37]) >= 5 else ""
            raw_contracts.append({
                "code": code,
                "name": parts[49].strip() if len(parts) > 49 and parts[49].strip() else f"沪深300期货{code[2:]}",
                "price": round(fut_price, 2),
                "vol": vol,
                "oi": oi,
                "quote_date": q_date_s,
                "quote_time": q_time_s,
            })

    if not spot_price or not raw_contracts:
        return {"ok": False, "error": "IF期货或沪深300现货返回为空"}

    contracts = []
    for c in raw_contracts:
        exp = expiry_map.get(c["code"])
        if not exp:
            continue
        try:
            qd = datetime.strptime(c["quote_date"], "%Y-%m-%d").date()
        except Exception:
            qd = today
        dte = max(1, (exp - qd).days)
        basis = round(c["price"] - spot_price, 2)
        basis_pct = round(basis / spot_price * 100.0, 3)
        ann_basis_pct = round(basis_pct * 365.0 / dte, 2)
        contracts.append({
            "code": c["code"],
            "name": c["name"],
            "price": c["price"],
            "expiry": exp.isoformat(),
            "dte": dte,
            "basis": basis,
            "basis_pct": basis_pct,
            "ann_basis_pct": ann_basis_pct,
            "vol": c["vol"],
            "oi": c["oi"],
            "quote_date": c["quote_date"],
            "quote_time": c["quote_time"],
        })

    if not contracts:
        return {"ok": False, "error": "未解析到有效IF合约"}

    contracts.sort(key=lambda x: x["expiry"])
    near = contracts[0]
    main = max(contracts, key=lambda x: x["oi"])
    ann = main["ann_basis_pct"]

    if ann <= -6.0:
        zone = "偏低（深贴水·对冲强）"
        level = "low"
        summary = f"主力合约 {main['code']} 年化贴水 {abs(ann):.2f}%（剩余 {main['dte']} 天），大资金愿意付较高成本对冲，期货端定价偏弱。"
    elif ann >= 1.0:
        zone = "偏高（升水·对冲弱）"
        level = "high"
        summary = f"主力合约 {main['code']} 年化升水 +{ann:.2f}%（剩余 {main['dte']} 天），对冲需求减弱、期货端定价偏积极。"
    else:
        zone = "中性（温和贴水）"
        level = "mid"
        summary = f"主力合约 {main['code']} 年化基差 {ann:+.2f}%（剩余 {main['dte']} 天），处于常态对冲贴水区间。"

    return {
        "ok": True,
        "date": main["quote_date"] or spot_date,
        "time": main["quote_time"],
        "spot_price": round(spot_price, 2),
        "spot_date": spot_date,
        "main": main,
        "near": near,
        "contracts": contracts,
        "zone": zone,
        "level": level,
        "summary": summary,
        "source": "新浪财经公开行情（中金所 IF）",
        "note": "已按剩余到期天数折算为年化基差率，避免直接比较远近月贴水幅度；正值=升水，负值=贴水。",
    }


def collect_option_pcr_510300() -> dict:
    months: list[str] = []
    for cate in ("510300ETF", "300ETF"):
        try:
            url = f"https://stock.finance.sina.com.cn/futures/api/openapi.php/StockOptionService.getStockName?exchange=null&cate={cate}"
            raw = _http_get_text(url, encoding="utf-8", timeout=8.0)
            obj = json.loads(raw)
            ms = ((obj.get("result") or {}).get("data") or {}).get("contractMonth") or []
            clean = sorted({str(x).strip() for x in ms if re.match(r"^\d{4}-\d{2}$", str(x).strip())})
            if clean:
                months = clean
                break
        except Exception:
            continue

    if not months:
        return {"ok": False, "error": "未获取到300ETF期权到期月份"}

    list_codes = []
    for ym in months:
        yymm = ym[2:4] + ym[5:7]
        list_codes.append(f"OP_UP_510300{yymm}")
        list_codes.append(f"OP_DOWN_510300{yymm}")

    list_text = _http_get_text("https://hq.sinajs.cn/list=" + ",".join(list_codes), encoding="gbk", timeout=8.0)
    calls: list[str] = []
    puts: list[str] = []
    for m in LINE_RE.finditer(list_text):
        key, body = m.group(1).strip(), m.group(2)
        codes = re.findall(r"CON_OP_\d+", body)
        if key.startswith("OP_UP_510300"):
            calls.extend(codes)
        elif key.startswith("OP_DOWN_510300"):
            puts.extend(codes)

    call_set = sorted(set(calls))
    put_set = sorted(set(puts))
    if not call_set or not put_set:
        return {"ok": False, "error": "未获取到510300期权合约列表"}

    side_map: dict[str, str] = {}
    for c in call_set:
        side_map[c] = "C"
    for p in put_set:
        side_map[p] = "P"

    all_codes = sorted(side_map.keys())
    call_vol = 0.0
    put_vol = 0.0
    call_oi = 0.0
    put_oi = 0.0
    matched_cnt = 0
    quote_date = datetime.now(CST).date().isoformat()
    quote_time = ""

    batch_size = 60
    for i in range(0, len(all_codes), batch_size):
        batch = all_codes[i:i + batch_size]
        txt = _http_get_text("https://hq.sinajs.cn/list=" + ",".join(batch), encoding="gbk", timeout=10.0)
        for m in LINE_RE.finditer(txt):
            key, body = m.group(1).strip(), m.group(2)
            if not body:
                continue
            parts = body.split(",")
            if len(parts) < 42:
                continue
            # Strictly verify underlying is 510300 so 500/50 options never mix in
            underlying = parts[36].strip()
            if underlying != "510300":
                continue
            side = side_map.get(key)
            if side not in ("C", "P"):
                continue
            oi = _f(parts[5], 0.0) or 0.0
            vol = _f(parts[41], 0.0) or 0.0
            if side == "C":
                call_oi += max(0.0, oi)
                call_vol += max(0.0, vol)
            else:
                put_oi += max(0.0, oi)
                put_vol += max(0.0, vol)
            matched_cnt += 1
            if len(parts[32]) >= 10 and parts[32][:4].isdigit():
                qd = parts[32][:10]
                qt = parts[32][11:19] if len(parts[32]) >= 19 else ""
                if (qd, qt) >= (quote_date if quote_time else "", quote_time):
                    quote_date = qd
                    quote_time = qt

    if matched_cnt == 0 or (call_vol <= 0 and call_oi <= 0):
        return {"ok": False, "error": "510300期权有效合约解析为空"}

    vol_pcr = round(put_vol / call_vol, 3) if call_vol > 0 else None
    oi_pcr = round(put_oi / call_oi, 3) if call_oi > 0 else None

    # Update rolling 60-day PCR history
    hist_doc = _read_json(PCR_HIST_FILE, {"items": []})
    hist_items = [x for x in (hist_doc.get("items") or []) if isinstance(x, dict) and x.get("d")]
    rec = {
        "d": quote_date,
        "vol_pcr": vol_pcr,
        "oi_pcr": oi_pcr,
        "put_vol": int(put_vol),
        "call_vol": int(call_vol),
        "put_oi": int(put_oi),
        "call_oi": int(call_oi),
    }
    by_day = {x["d"]: x for x in hist_items}
    by_day[quote_date] = rec
    sorted_hist = [by_day[d] for d in sorted(by_day.keys())[-60:]]
    _write_json(PCR_HIST_FILE, {"updated_at": _now_iso(), "underlying": "510300", "items": sorted_hist})

    def _ma5(field: str) -> float | None:
        vals = [x[field] for x in sorted_hist[-5:] if x.get(field) is not None]
        if not vals:
            return None
        return round(sum(vals) / len(vals), 3)

    vol_ma5 = _ma5("vol_pcr")
    oi_ma5 = _ma5("oi_pcr")

    ref_oi = oi_pcr if oi_pcr is not None else vol_pcr
    if ref_oi is None:
        sentiment, s_level = "待确认", "mid"
    elif ref_oi >= 1.15:
        sentiment, s_level = "防守偏强（买保险人多）", "high"
    elif ref_oi <= 0.75:
        sentiment, s_level = "进攻偏热（买认购人多）", "low"
    else:
        sentiment, s_level = "多空均衡（常规区间）", "mid"

    return {
        "ok": True,
        "underlying": "510300",
        "underlying_name": "沪深300ETF期权",
        "date": quote_date,
        "time": quote_time,
        "months": months,
        "contract_count": matched_cnt,
        "vol_pcr": vol_pcr,
        "oi_pcr": oi_pcr,
        "vol_pcr_ma5": vol_ma5,
        "oi_pcr_ma5": oi_ma5,
        "put_vol": int(put_vol),
        "call_vol": int(call_vol),
        "put_oi": int(put_oi),
        "call_oi": int(call_oi),
        "sentiment": sentiment,
        "level": s_level,
        "history_days": len(sorted_hist),
        "source": "新浪财经公开期权行情（仅 510300）",
        "note": "成交量 PCR 与持仓量 PCR 严格分列，且仅统计 510300（不与中证500/上证50期权混算）；看 5 日趋势比单日读数更稳。",
    }


def collect_fx_realtime() -> dict:
    url = "https://hq.sinajs.cn/list=fx_susdcnh,fx_susdcny"
    text = _http_get_text(url, encoding="gbk", timeout=6.0)
    out: dict = {}
    for m in LINE_RE.finditer(text):
        key, body = m.group(1).strip(), m.group(2)
        if not body:
            continue
        parts = body.split(",")
        if len(parts) < 18:
            continue
        price = _f(parts[1])
        prev = _f(parts[3])
        if not price or price <= 0:
            continue
        pct = round((price - prev) / prev * 100.0, 2) if (prev and prev > 0) else None
        rec = {
            "price": round(price, 4),
            "prev": round(prev, 4) if prev else None,
            "pct_chg": pct,
            "date": parts[17][:10] if len(parts[17]) >= 10 else datetime.now(CST).date().isoformat(),
            "time": parts[0][:8] if parts[0] else "",
            "source": "新浪财经实时外汇",
        }
        if key == "fx_susdcnh":
            rec["symbol"] = "USDCNH"
            rec["name"] = "离岸人民币"
            out["usdcnh"] = rec
        elif key == "fx_susdcny":
            rec["symbol"] = "USDCNY"
            rec["name"] = "在岸人民币"
            out["usdcny"] = rec
    if not out:
        return {"ok": False, "error": "实时外汇返回为空"}
    out["ok"] = True
    return out


def main() -> int:
    if PAUSE_FLAG.exists():
        print("PAUSE_ALL active, skipping ingest_three_layer")
        return 0
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm_handler)
        signal.alarm(60)
    try:
        prev = _read_json(OUT_FILE, {})
        result: dict = {
            "ok": True,
            "updated_at": _now_iso(),
        }

        for key, fn in (
            ("if_basis", collect_if_basis),
            ("option_pcr", collect_option_pcr_510300),
            ("fx", collect_fx_realtime),
        ):
            try:
                data = fn()
                if data.get("ok"):
                    data["stale"] = False
                    result[key] = data
                elif isinstance(prev.get(key), dict) and prev[key].get("ok"):
                    fallback = dict(prev[key])
                    fallback["stale"] = True
                    fallback["last_error"] = data.get("error")
                    result[key] = fallback
                else:
                    result[key] = data
            except Exception as e:
                if isinstance(prev.get(key), dict) and prev[key].get("ok"):
                    fallback = dict(prev[key])
                    fallback["stale"] = True
                    fallback["last_error"] = str(e)
                    result[key] = fallback
                else:
                    result[key] = {"ok": False, "error": str(e)}

        result["ok"] = any(
            isinstance(result.get(k), dict) and result[k].get("ok")
            for k in ("if_basis", "option_pcr", "fx")
        )
        _write_json(OUT_FILE, result)

        if_m = ((result.get("if_basis") or {}).get("main")) or {}
        pcr = result.get("option_pcr") or {}
        cnh = ((result.get("fx") or {}).get("usdcnh")) or {}
        print(json.dumps({
            "ok": result["ok"],
            "if_ok": (result.get("if_basis") or {}).get("ok"),
            "if_main": if_m.get("code"),
            "if_ann_basis_pct": if_m.get("ann_basis_pct"),
            "pcr_ok": pcr.get("ok"),
            "vol_pcr": pcr.get("vol_pcr"),
            "oi_pcr": pcr.get("oi_pcr"),
            "fx_ok": (result.get("fx") or {}).get("ok"),
            "usdcnh": cnh.get("price"),
        }, ensure_ascii=False))
        return 0
    finally:
        if hasattr(signal, "SIGALRM"):
            signal.alarm(0)


if __name__ == "__main__":
    raise SystemExit(main())
