# -*- coding: utf-8 -*-
"""补充新闻采集器：金十快讯 + 新浪7x24 + 环球时报（英文）。

背景：NAS 国内网络无法直连 Reuters/Bloomberg/BBC/SCMP，
这三家国内可达源会转载/翻译海外媒体与头部投行观点（"据路透/彭博"、"高盛预计"）。

入库到 market.sqlite news 表（UNIQUE(source,url,title,published_at) 去重），
入库时打标：category=财经/综合，title 前缀 [投行观点] / [政策] / [宏观数据] 便于墙上关键词卡命中。

用法（NAS 主机）：
  python3 news_ingest.py [--db /vol1/1000/Stock/db/market.sqlite] [--pages 2] [--quiet]
建议 cron 每 30 分钟一轮。
"""
from __future__ import annotations

import argparse
import json
import re
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta
from html import unescape
from pathlib import Path
from urllib.request import Request, urlopen

CST = timezone(timedelta(hours=8))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

BANKS = ["高盛", "摩根士丹利", "大摩", "摩根大通", "小摩", "花旗", "汇丰", "瑞银",
         "德意志银行", "德银", "野村", "巴克莱", "麦格理", "中金公司", "中信证券",
         "Goldman", "Morgan Stanley", "JPMorgan", "Citi", "HSBC", "UBS", "Nomura"]
POLICY = ["国常会", "政治局", "降准", "降息", "LPR", "财政", "稳增长", "证监会",
          "国务院", "化债", "专项债", "财政部", "发改委", "中国人民银行", "人民银行"]
POLICY_EXCLUDE = ["日本央行", "日银", "欧洲央行", "英国央行", "韩国央行", "美联储", "国债期货"]
MACRO = ["出口", "进口", "贸易顺差", "进出口", "海关", "CPI", "PPI", "PMI", "GDP",
         "社融", "信贷", "黄金储备", "外汇储备", "失业率", "社会消费品零售"]
# 打宏观标签前先排除板块行情/个股类噪声（"零售板块"≠零售数据）
MACRO_EXCLUDE = ["板块", "涨停", "跌停", "概念股", "个股", "早盘", "午评", "收评", "股价"]
LIVELIHOOD = ["就业", "失业", "物价", "菜价", "猪价", "医疗", "医保", "教育", "学费", "住房", "房贷",
              "保障房", "养老", "社保", "育儿", "托育", "电价", "油价", "水价", "燃气", "居民收入",
              "工资", "以旧换新", "消费补贴", "春运", "民生"]
LIVELIHOOD_EXCLUDE = ["概念股", "涨停", "跌停"]

TAG_RE = re.compile(r"<[^>]+>")


def http_get(url: str, headers: dict | None = None, timeout: int = 15) -> bytes:
    h = {"User-Agent": UA, "Accept": "*/*"}
    if headers:
        h.update(headers)
    with urlopen(Request(url, headers=h), timeout=timeout) as r:
        return r.read()


def strip_html(s: str) -> str:
    return unescape(TAG_RE.sub("", s or "")).strip()


def classify(text: str) -> str:
    """返回标题前缀标签（可叠加），供墙上关键词卡命中 title。"""
    tags = []
    if any(k in text for k in BANKS):
        tags.append("投行观点")
    if any(k in text for k in POLICY) and not any(k in text for k in POLICY_EXCLUDE):
        tags.append("政策")
    if any(k in text for k in MACRO) and not any(k in text for k in MACRO_EXCLUDE):
        tags.append("宏观数据")
    if any(k in text for k in LIVELIHOOD) and not any(k in text for k in LIVELIHOOD_EXCLUDE):
        tags.append("民生")
    return ("[" + "·".join(tags) + "] ") if tags else ""


def fetch_jin10(pages: int = 1) -> list[tuple]:
    rows, max_time = [], ""
    for _ in range(pages):
        from urllib.parse import quote
        url = ("https://flash-api.jin10.com/get_flash_list?channel=-8200&vip=1"
               + (f"&max_time={quote(max_time)}" if max_time else ""))
        obj = json.loads(http_get(url, {"x-app-id": "bVBF4FyRTn5NJF5n", "x-version": "1.0.0",
                                        "Referer": "https://www.jin10.com/"}))
        items = obj.get("data") or []
        if not items:
            break
        for it in items:
            d = it.get("data") or {}
            content = strip_html(d.get("content") or "")
            if not content:
                continue
            title = strip_html(d.get("title") or "")
            if not title:
                m = re.match(r"【(.+?)】", content)
                title = m.group(1) if m else content[:40]
            pa = it.get("time")  # 'YYYY-MM-DD HH:MM:SS' 北京时间
            try:
                pa = datetime.strptime(pa, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST).isoformat()
            except Exception:
                continue
            link = d.get("link") or f"https://xnews.jin10.com/details/{it.get('id')}"
            body = content
            title = classify(title + content[:120]) + title
            rows.append(("金十数据", "A2", "财经", pa, title[:200], body[:4000], link))
        max_time = items[-1].get("time", "")
        time.sleep(0.5)
    return rows


def fetch_sina(pages: int = 2) -> list[tuple]:
    rows = []
    for page in range(1, pages + 1):
        url = ("https://zhibo.sina.com.cn/api/zhibo/feed?zhibo_id=152"
               f"&page={page}&page_size=50&tag_id=0&type=0")
        obj = json.loads(http_get(url, {"Referer": "https://finance.sina.com.cn/7x24/"}))
        items = (((obj.get("result") or {}).get("data") or {}).get("feed") or {}).get("list") or []
        if not items:
            break
        for it in items:
            content = strip_html(it.get("rich_text") or "")
            if not content:
                continue
            m = re.match(r"【(.+?)】", content)
            title = m.group(1) if m else content[:40]
            pa = it.get("create_time")
            try:
                pa = datetime.strptime(pa, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST).isoformat()
            except Exception:
                continue
            link = it.get("docurl") or f"https://finance.sina.com.cn/7x24/#{it.get('id')}"
            title = classify(title + content[:120]) + title
            rows.append(("新浪7x24", "A2", "财经", pa, title[:200], content[:4000], link))
        time.sleep(0.5)
    return rows


def fetch_globaltimes() -> list[tuple]:
    """环球时报英文列表页：标题+链接；发布时间从 URL /page/YYYYMM/ 推月份（保守口径）。"""
    rows = []
    for sec in ("business", "china"):
        try:
            html = http_get(f"https://www.globaltimes.cn/{sec}/", timeout=20).decode("utf-8", "replace")
        except Exception:
            continue
        for m in re.finditer(
                r'href="(https://www\.globaltimes\.cn/page/(\d{6})/\d+\.shtml)"[^>]*>([^<]{15,150})</a>',
                html):
            link, ym, title = m.group(1), m.group(2), unescape(m.group(3)).strip()
            # 只有年月，用当月1日 00:00 作保守时间（墙上按7天窗口会略宽，gaps已明示）
            pa = datetime(int(ym[:4]), int(ym[4:6]), 1, tzinfo=CST).isoformat()
            title = classify(title) + title
            rows.append(("环球时报GT", "A2", "财经", pa, title[:200], title, link))
        time.sleep(0.5)
    # 同 URL 去重（business/china 可能重复）
    seen, out = set(), []
    for r in rows:
        if r[6] not in seen:
            seen.add(r[6])
            out.append(r)
    return out


def upsert(db: str, rows: list[tuple]) -> int:
    if not rows:
        return 0
    now = datetime.now(CST).isoformat(timespec="seconds")
    last_err = None
    for attempt in range(5):
        con = None
        try:
            con = sqlite3.connect(db, timeout=60)
            try:
                con.execute("PRAGMA journal_mode=WAL;")
                con.execute("PRAGMA busy_timeout=60000;")
                con.execute("PRAGMA synchronous=NORMAL;")
            except Exception:
                pass
            n = 0
            for r in rows:
                cur = con.execute(
                    "INSERT OR IGNORE INTO news(source,tier,category,published_at,title,body,url,fetched_at) "
                    "VALUES(?,?,?,?,?,?,?,?)", (*r, now))
                n += cur.rowcount
            con.commit()
            return n
        except sqlite3.OperationalError as e:
            last_err = e
            if "locked" not in str(e).lower() and "busy" not in str(e).lower():
                raise
            time.sleep(3 * (attempt + 1))
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
    if last_err:
        raise last_err
    return 0


def retag(db: str) -> int:
    """按当前词表重算三个新源的标题标签（修正早期宽词表误标）。"""
    con = sqlite3.connect(db, timeout=60)
    try:
        con.execute("PRAGMA journal_mode=WAL;")
        con.execute("PRAGMA busy_timeout=60000;")
    except Exception:
        pass
    rows = con.execute(
        "SELECT id,title,body FROM news WHERE source IN ('金十数据','新浪7x24','环球时报GT')"
    ).fetchall()
    n = 0
    for rid, title, body in rows:
        base = re.sub(r"^\[(投行观点|政策|宏观数据|·)+\]\s*", "", title or "")
        new = classify(base + (body or "")[:120]) + base
        if new != title:
            con.execute("UPDATE news SET title=? WHERE id=?", (new, rid))
            n += 1
    con.commit()
    con.close()
    return n


def _alarm_handler(signum, frame):
    raise TimeoutError("news_ingest_extra exceeded hard 90s watchdog deadline")


def _record_latency(db_path: str, fetched_at: str, latencies: list[dict]) -> None:
    if not latencies:
        return
    out = Path(db_path).resolve().parent.parent / "meta" / "news_latency_latest.json"
    by_src: dict[str, list[float]] = {}
    for x in latencies:
        by_src.setdefault(x["source"], []).append(x["latency_sec"])
    stats = {}
    for src, vals in by_src.items():
        vals_s = sorted(vals)
        n = len(vals_s)
        stats[src] = {
            "count": n,
            "p50_sec": round(vals_s[n // 2], 1),
            "p95_sec": round(vals_s[min(n - 1, int(n * 0.95))], 1),
            "max_sec": round(vals_s[-1], 1),
        }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps({"updated_at": fetched_at, "sources": stats}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="${STOCK_ROOT:-./data}/db/market.sqlite")
    ap.add_argument("--pages", type=int, default=2)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--retag", action="store_true", help="只重算已有条目标签后退出")
    args = ap.parse_args()
    root = Path(args.db).resolve().parent.parent
    if (root / "meta" / "_locks" / "PAUSE_ALL").exists() or (root / "meta" / "_dead_letter" / "PAUSE_news_extra").exists():
        if not args.quiet:
            print("PAUSED: skipping news_ingest_extra", flush=True)
        return
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm_handler)
        signal.alarm(90)
    if args.retag:
        print(f"retagged={retag(args.db)}", flush=True)
        return
    total = 0
    now_dt = datetime.now(CST)
    fetched_at = now_dt.isoformat(timespec="seconds")
    latencies: list[dict] = []
    for name, fn in (("jin10", lambda: fetch_jin10(args.pages)),
                     ("sina7x24", lambda: fetch_sina(args.pages)),
                     ("globaltimes", fetch_globaltimes)):
        try:
            rows = fn()
            n = upsert(args.db, rows)
            total += n
            for r in rows:
                if r[0] == "环球时报GT":
                    continue
                try:
                    dt = datetime.fromisoformat(r[3])
                    lag = (now_dt - dt).total_seconds()
                    if 0 <= lag <= 86400:
                        latencies.append({"source": r[0], "latency_sec": lag})
                except Exception:
                    pass
            if not args.quiet:
                print(f"[{name}] fetched={len(rows)} new={n}", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"[{name}] ERROR {e}", file=sys.stderr, flush=True)
    try:
        _record_latency(args.db, fetched_at, latencies)
    except Exception:
        pass
    if not args.quiet:
        print(f"TOTAL new={total}", flush=True)


if __name__ == "__main__":
    main()
