#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Layered hot-media & official-media frontpage collector + persistent hotspot tracker.

Modes:
  --mode fast      : Weibo hot search + Douyin hot list + CLS telegraph (recommend: 15m daytime / 60m night)
  --mode frontpage : Xinhua + ThePaper + Ifeng Finance + Wenweipo + Huanqiu CN (recommend: 30m daytime / 2h night)
  --mode all       : Run both fast and frontpage in one pass

Outputs:
  1. Upserts filtered items into db/market.sqlite `news` table (WAL + INSERT OR IGNORE).
  2. Updates meta/hot_topics_tracker.json with 72h clustered persistent hotspots & per-source stats.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from html import unescape
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

CST = timezone(timedelta(hours=8))
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
)

# Tagging rules (consistent with news_ingest_extra.py)
BANKS = [
    "高盛", "摩根士丹利", "大摩", "摩根大通", "小摩", "花旗", "汇丰", "瑞银",
    "德意志银行", "德银", "野村", "巴克莱", "麦格理", "中金公司", "中信证券",
    "Goldman", "Morgan Stanley", "JPMorgan", "Citi", "HSBC", "UBS", "Nomura",
]
POLICY = [
    "国常会", "政治局", "降准", "降息", "LPR", "财政", "稳增长", "证监会",
    "国务院", "化债", "专项债", "财政部", "发改委", "中国人民银行", "人民银行",
    "工信部", "商务部", "医保", "新规", "印发", "出台",
]
POLICY_EXCLUDE = ["日本央行", "日银", "欧洲央行", "英国央行", "韩国央行", "美联储", "国债期货"]
MACRO = [
    "出口", "进口", "贸易顺差", "进出口", "海关", "CPI", "PPI", "PMI", "GDP",
    "社融", "信贷", "黄金储备", "外汇储备", "失业率", "社会消费品零售", "世行", "IMF",
]
MACRO_EXCLUDE = ["板块", "涨停", "跌停", "概念股", "个股", "早盘", "午评", "收评", "股价"]
LIVELIHOOD = [
    "就业", "失业", "物价", "菜价", "猪价", "猪肉", "牛肉", "食品安全", "病猪",
    "医疗", "医保", "抗癌", "教育", "学费", "住房", "房贷", "保障房", "养老",
    "社保", "育儿", "托育", "电价", "油价", "水价", "燃气", "居民收入", "工资",
    "以旧换新", "消费补贴", "春运", "民生", "抽查", "不合格", "召回", "旅游", "冰雪", "文旅",
]
LIVELIHOOD_EXCLUDE = ["概念股", "涨停", "跌停"]

# Social-hotlist retain keywords (macro / policy / sector / livelihood / food safety / tourism)
KEEP_KEYWORDS = [
    # Macro & policy & regulation
    "央行", "降息", "降准", "LPR", "美联储", "关税", "制裁", "法案", "财政", "发改委",
    "商务部", "证监会", "工信部", "医保", "国常会", "经济", "GDP", "CPI", "PPI", "汇率",
    "人民币", "美元", "世行", "IMF", "国企", "央企", "反垄断", "约谈", "通报", "立案",
    "双开", "调查", "查处", "整改", "新规", "标准", "补贴", "以旧换新", "增速", "预期",
    "贸易", "出口", "进口", "港口", "税收", "印花税", "养老金", "社保", "社保基金",
    # Industry, consumer & livelihood crises
    "猪肉", "生猪", "牛肉", "禽流感", "畜牧", "粮油", "农产品", "食品安全", "病猪",
    "抽查", "不合格", "召回", "涨价", "降价", "旅游", "冰雪", "景区", "文旅", "机票",
    "酒店", "餐饮", "消费", "汽车", "新能源", "电动车", "电池", "锂电", "光伏", "风电",
    "芯片", "半导体", "光刻机", "AI", "人工智能", "机器人", "大模型", "DeepSeek",
    "算力", "英伟达", "华为", "苹果", "谷歌", "微软", "特斯拉", "小米", "美团", "阿里",
    "拼多多", "腾讯", "快手", "京东", "携程", "医药", "抗癌", "医院", "房地产", "楼市",
    "房价", "房贷", "快递", "出行", "出租车", "网约车", "铁路", "高铁", "航空", "航运",
    "裁员", "就业", "银行", "基金", "券商", "保险", "A股", "港股", "美股", "IPO",
    "涨停", "跌停", "暴跌", "暴涨", "退市", "清仓", "黄金", "原油", "油价", "铜价",
    "煤价", "电价", "电力", "核电", "水电", "天然气", "地震", "台风", "洪涝", "停产",
]

# Pure entertainment / gossip noise markers (filtered out when no KEEP_KEYWORD matches)
NOISE_KEYWORDS = [
    "恋爱", "分手", "结婚", "离婚", "官宣", "穿搭", "综艺", "剧组", "粉丝", "演唱会",
    "热播", "电影票房", "男主", "女主", "同框", "生图", "造型", "恋情", "绯闻",
    "出轨", "求婚", "婚礼", "宝宝", "孕肚", "网红", "颜值", "素颜", "表情包", "播客",
    "吃饺子", "饺子", "冬至快乐", "晚安", "早安", "生日快乐", "祝贺", "杜兰特",
    "詹姆斯", "梅西", "C罗", "阿斯顿维拉", "切尔西", "曼联", "阿森纳", "皇马", "巴萨",
    "NBA", "英超", "西甲", "欧冠", "世界杯", "电竞", "游戏", "王者", "原神",
]

OFFICIAL_SOURCES = {"新华网", "新闻联播", "澎湃新闻", "香港文汇报", "环球网", "中国新闻网", "中国新闻网滚动", "环球时报GT"}
POLICY_VOICE_WORDS = ("回应", "通报", "调查", "约谈", "印发", "出台", "表态", "发声", "纳入", "查处", "标准", "规范", "部署", "批复", "启动", "立案", "双开", "召回")

BOILERPLATE_4 = {
    "新闻联播", "中国经济", "最新消息", "今日焦点", "今日要闻", "每日市场", "财经早餐",
    "市场要闻", "全球市场", "一图看懂", "持续更新", "重磅消息", "权威发布", "刚刚宣布",
    "2026", "12月2", "12月1", "人民币市", "国际油价", "纽约股市",
}

TAG_RE = re.compile(r"<[^>]+>")

SOURCE_FREQ_META = {
    "微博热搜": "高频 15分钟(8-22点) / 60分钟(夜间)",
    "抖音热榜": "高频 15分钟(8-22点) / 60分钟(夜间)",
    "财联社": "高频 15分钟(8-22点) / 60分钟(夜间)",
    "新华网": "中频 30分钟(8-22点) / 2小时(夜间)",
    "澎湃新闻": "中频 30分钟(8-22点) / 2小时(夜间)",
    "凤凰财经": "中频 30分钟(8-22点) / 2小时(夜间)",
    "香港文汇报": "中频 30分钟(8-22点) / 2小时(夜间)",
    "环球网": "中频 30分钟(8-22点) / 2小时(夜间)",
}


def http_get(url: str, headers: dict | None = None, timeout: int = 15) -> bytes:
    h = {"User-Agent": UA, "Accept": "text/html,application/json,*/*;q=0.8"}
    if headers:
        h.update(headers)
    with urlopen(Request(url, headers=h), timeout=timeout) as r:
        return r.read()


def strip_html(s: str) -> str:
    return re.sub(r"\s+", " ", unescape(TAG_RE.sub("", s or ""))).strip()


def classify(text: str) -> str:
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


def load_dynamic_watchlist_kws(root: Path) -> list[str]:
    kws: list[str] = []
    gp = root / "meta" / "watchlist_graph.json"
    if not gp.exists():
        return kws
    try:
        doc = json.loads(gp.read_text(encoding="utf-8"))
        for entry in (doc or {}).values():
            if not isinstance(entry, dict):
                continue
            dims = entry.get("dims") or {}
            for arr in (dims.get("company"), dims.get("sector")):
                for x in (arr or []):
                    sx = str(x).strip()
                    if len(sx) >= 2 and not sx.isdigit():
                        kws.append(sx)
            l1 = dims.get("up_down_l1") or {}
            comp = dims.get("competition") or {}
            for arr in (l1.get("companies"), comp.get("rivals")):
                for x in (arr or []):
                    sx = str(x).strip()
                    if len(sx) >= 2 and not sx.isdigit():
                        kws.append(sx)
    except Exception:
        pass
    return sorted(set(kws))


def should_keep_social_topic(word: str, dynamic_kws: list[str]) -> bool:
    w = (word or "").strip()
    if len(w) < 3:
        return False
    wl = w.lower()
    if any(k.lower() in wl for k in KEEP_KEYWORDS):
        return True
    if any(k.lower() in wl for k in dynamic_kws):
        return True
    if any(n.lower() in wl for n in NOISE_KEYWORDS):
        return False
    return False


# ---------------------------------------------------------------------------
# Fast sources: Weibo, Douyin, CLS
# ---------------------------------------------------------------------------
def fetch_weibo_hot(dynamic_kws: list[str]) -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    raw = http_get("https://weibo.com/ajax/side/hotSearch", {"Referer": "https://weibo.com/"}, timeout=12)
    obj = json.loads(raw.decode("utf-8", "replace"))
    rt = (obj.get("data") or {}).get("realtime") or []
    rows: list[tuple] = []
    cluster_items: list[dict] = []
    for idx, x in enumerate(rt):
        if x.get("is_ad"):
            continue
        word = strip_html(x.get("word") or x.get("note") or "")
        if not should_keep_social_topic(word, dynamic_kws):
            continue
        heat = int(x.get("num") or x.get("raw_hot") or 0)
        rank = int(x.get("realpos") or (idx + 1))
        url = f"https://s.weibo.com/weibo?q={quote(word)}"
        title = classify(word) + f"[微博热搜#{rank}] {word}"
        body = f"微博实时热搜第{rank}位，热度 {heat:,}，话题：{word}"
        rows.append(("微博热搜", "B", "舆情热榜", now_iso, title[:200], body[:1000], url))
        cluster_items.append({
            "source": "微博热搜", "title": word, "url": url,
            "published_at": now_iso, "heat": heat, "rank": rank,
        })
    return rows, cluster_items, len(rt)


def fetch_douyin_hot(dynamic_kws: list[str]) -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    wl = []
    urls = [
        "https://aweme.snssdk.com/aweme/v1/hot/search/list/",
        "https://www.iesdouyin.com/web/api/v2/hotsearch/billboard/word/",
    ]
    last_err = None
    for u in urls:
        try:
            obj = json.loads(http_get(u, timeout=12).decode("utf-8", "replace"))
            wl = (obj.get("data") or {}).get("word_list") or obj.get("word_list") or []
            if wl:
                break
        except Exception as e:
            last_err = e
    if not wl and last_err:
        raise last_err
    rows: list[tuple] = []
    cluster_items: list[dict] = []
    for idx, x in enumerate(wl):
        word = strip_html(x.get("word") or "")
        if not should_keep_social_topic(word, dynamic_kws):
            continue
        heat = int(x.get("hot_value") or 0)
        rank = idx + 1
        url = f"https://www.douyin.com/search/{quote(word)}"
        title = classify(word) + f"[抖音热榜#{rank}] {word}"
        body = f"抖音实时热榜第{rank}位，热度 {heat:,}，话题：{word}"
        rows.append(("抖音热榜", "B", "舆情热榜", now_iso, title[:200], body[:1000], url))
        cluster_items.append({
            "source": "抖音热榜", "title": word, "url": url,
            "published_at": now_iso, "heat": heat, "rank": rank,
        })
    return rows, cluster_items, len(wl)


def fetch_cls_telegraph() -> tuple[list[tuple], list[dict], int]:
    try:
        import akshare as ak
    except Exception:
        return [], [], 0
    df = ak.stock_info_global_cls(symbol="全部")
    if df is None or df.empty:
        return [], [], 0
    rows: list[tuple] = []
    cluster_items: list[dict] = []
    for _, r in df.iterrows():
        raw_title = strip_html(str(r.get("标题") or ""))
        content = strip_html(str(r.get("内容") or ""))
        if not content and not raw_title:
            continue
        title = raw_title
        if not title:
            m = re.match(r"【(.+?)】", content)
            title = m.group(1).strip() if m else content[:45]
        d_str = str(r.get("发布日期") or "").strip()
        t_str = str(r.get("发布时间") or "").strip()
        try:
            pa = datetime.strptime(f"{d_str} {t_str}", "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST).isoformat()
        except Exception:
            pa = datetime.now(CST).isoformat(timespec="seconds")
        uid = hashlib.md5(f"{pa}|{title}".encode("utf-8")).hexdigest()[:12]
        url = f"https://www.cls.cn/telegraph#{uid}"
        tagged_title = classify(title + content[:120]) + title
        rows.append(("财联社", "A2", "财经", pa, tagged_title[:200], content[:4000], url))
        if len(title) >= 8:
            cluster_items.append({"source": "财联社", "title": title, "url": url, "published_at": pa, "heat": 0})
    return rows, cluster_items, len(df)


# ---------------------------------------------------------------------------
# Frontpage sources: Xinhua, ThePaper, Ifeng Finance, Wenweipo, Huanqiu CN
# ---------------------------------------------------------------------------
def fetch_xinhua() -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    today_ymd = datetime.now(CST).strftime("%Y%m%d")
    seen: set[str] = set()
    rows: list[tuple] = []
    cluster_items: list[dict] = []
    endpoints = [
        ("财经", "http://www.news.cn/fortune/index.htm"),
        ("政务", "http://www.news.cn/politics/index.htm"),
    ]
    pat = re.compile(r'<a[^>]+href="(https?://(?:www\.)?news\.cn/[^"]*202\d{5}/[^"]+\.html?|/[a-z0-9_]+/202\d{5}/[^"]+\.html?)"[^>]*>(.*?)</a>', re.S | re.I)
    for cat, page_url in endpoints:
        try:
            html = http_get(page_url, timeout=14).decode("utf-8", "replace")
        except Exception:
            continue
        for href, raw_t in pat.findall(html):
            title = strip_html(raw_t)
            if not (8 <= len(title) <= 65):
                continue
            url = href if href.startswith("http") else f"http://www.news.cn{href}"
            if url in seen or title in seen:
                continue
            seen.add(url)
            seen.add(title)
            ym = re.search(r"/(202\d)(\d{2})(\d{2})/", url)
            if ym:
                pa = f"{ym.group(1)}-{ym.group(2)}-{ym.group(3)}T08:00:00+08:00"
                if f"{ym.group(1)}{ym.group(2)}{ym.group(3)}" == today_ymd:
                    pa = now_iso
            else:
                pa = now_iso
            tagged = classify(title) + title
            rows.append(("新华网", "A1", cat, pa, tagged[:200], title, url))
            cluster_items.append({"source": "新华网", "title": title, "url": url, "published_at": pa, "heat": 0})
            if len(rows) >= 50:
                break
        time.sleep(0.3)
    return rows, cluster_items, len(rows)


def fetch_thepaper() -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    obj = json.loads(http_get("https://cache.thepaper.cn/contentapi/wwwIndex/rightSidebar", timeout=14).decode("utf-8", "replace"))
    data = obj.get("data") or {}
    buckets = [
        ("综合热榜", data.get("hotNews") or []),
        ("财经", data.get("financialInformationNews") or []),
        ("要闻", data.get("morningEveningNews") or []),
    ]
    seen: set[str] = set()
    rows: list[tuple] = []
    cluster_items: list[dict] = []
    for cat, items in buckets:
        if not isinstance(items, list):
            continue
        for x in items:
            if not isinstance(x, dict):
                continue
            title = strip_html(x.get("name") or x.get("title") or "")
            cid = str(x.get("contId") or "").strip()
            if not title or not cid or cid in seen:
                continue
            seen.add(cid)
            url = f"https://www.thepaper.cn/newsDetail_forward_{cid}"
            ptl = x.get("pubTimeLong")
            if ptl:
                try:
                    pa = datetime.fromtimestamp(int(ptl) / 1000.0, tz=CST).isoformat(timespec="seconds")
                except Exception:
                    pa = now_iso
            else:
                pa = now_iso
            tagged = classify(title) + title
            rows.append(("澎湃新闻", "A2", cat, pa, tagged[:200], title, url))
            cluster_items.append({"source": "澎湃新闻", "title": title, "url": url, "published_at": pa, "heat": 0})
    return rows, cluster_items, len(rows)


def fetch_ifeng_finance() -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    html = http_get("https://finance.ifeng.com/", timeout=14).decode("utf-8", "replace")
    pat1 = re.compile(r'"title":"([^"]{8,60})","url":"(https?:\\/\\/finance\.ifeng\.com\\/c\\/[^"]+)"')
    pat2 = re.compile(r'<a[^>]+href="((?:https?:)?//finance\.ifeng\.com/c/[^"]+)"[^>]*>(.*?)</a>', re.S)
    seen: set[str] = set()
    rows: list[tuple] = []
    cluster_items: list[dict] = []

    def _add(raw_u: str, raw_t: str) -> None:
        url = raw_u.replace(r"\/", "/")
        if url.startswith("//"):
            url = "https:" + url
        title = strip_html(raw_t)
        if not (8 <= len(title) <= 60) or url in seen or title in seen:
            return
        seen.add(url)
        seen.add(title)
        tagged = classify(title) + title
        rows.append(("凤凰财经", "A2", "财经", now_iso, tagged[:200], title, url))
        cluster_items.append({"source": "凤凰财经", "title": title, "url": url, "published_at": now_iso, "heat": 0})

    for t, u in pat1.findall(html):
        _add(u, t)
    for u, t in pat2.findall(html):
        _add(u, t)
        if len(rows) >= 40:
            break
    return rows[:40], cluster_items[:40], len(rows[:40])


def fetch_wenweipo() -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    html = http_get("https://www.wenweipo.com/", timeout=14).decode("utf-8", "replace")
    pat1 = re.compile(r'<a[^>]+href="(https?://www\.wenweipo\.com/a/202\d\d{2}/\d{2}/[^"]+)"[^>]*title="([^"]{8,65})"')
    pat2 = re.compile(r'<a[^>]+href="(https?://www\.wenweipo\.com/a/202\d\d{2}/\d{2}/[^"]+)"[^>]*>(.*?)</a>', re.S)
    seen: set[str] = set()
    rows: list[tuple] = []
    cluster_items: list[dict] = []

    def _add(url: str, raw_t: str) -> None:
        title = strip_html(raw_t)
        if not (8 <= len(title) <= 65) or url in seen or title in seen:
            return
        seen.add(url)
        seen.add(title)
        m = re.search(r"/a/(\d{4})(\d{2})/(\d{2})/", url)
        pa = f"{m.group(1)}-{m.group(2)}-{m.group(3)}T09:00:00+08:00" if m else now_iso
        tagged = classify(title) + title
        rows.append(("香港文汇报", "A2", "港澳要闻", pa, tagged[:200], title, url))
        cluster_items.append({"source": "香港文汇报", "title": title, "url": url, "published_at": pa, "heat": 0})

    for u, t in pat1.findall(html):
        _add(u, t)
    for u, t in pat2.findall(html):
        _add(u, t)
        if len(rows) >= 35:
            break
    return rows[:30], cluster_items[:30], len(rows[:30])


def fetch_huanqiu_cn() -> tuple[list[tuple], list[dict], int]:
    now_iso = datetime.now(CST).isoformat(timespec="seconds")
    html = http_get("https://www.huanqiu.com/", timeout=14).decode("utf-8", "replace")
    pat = re.compile(r'<a[^>]+href="(https?://[^"]*huanqiu\.com/article/[A-Za-z0-9]+)"[^>]*>(.*?)</a>', re.S)
    seen: set[str] = set()
    rows: list[tuple] = []
    cluster_items: list[dict] = []
    for url, raw_t in pat.findall(html):
        title = strip_html(raw_t)
        if not (8 <= len(title) <= 65) or url in seen or title in seen:
            continue
        seen.add(url)
        seen.add(title)
        cat = "国际" if "world.huanqiu" in url else ("财经" if "finance.huanqiu" in url else "时政")
        tagged = classify(title) + title
        rows.append(("环球网", "A2", cat, now_iso, tagged[:200], title, url))
        cluster_items.append({"source": "环球网", "title": title, "url": url, "published_at": now_iso, "heat": 0})
        if len(rows) >= 35:
            break
    return rows, cluster_items, len(rows)


# ---------------------------------------------------------------------------
# Database upsert (WAL + busy timeout)
# ---------------------------------------------------------------------------
def upsert_news(db_path: Path, rows: list[tuple]) -> int:
    if not rows:
        return 0
    now = datetime.now(CST).isoformat(timespec="seconds")
    last_err = None
    for attempt in range(5):
        con = None
        try:
            con = sqlite3.connect(str(db_path), timeout=60)
            con.execute("PRAGMA journal_mode=WAL;")
            con.execute("PRAGMA busy_timeout=60000;")
            con.execute("PRAGMA synchronous=NORMAL;")
            n = 0
            for r in rows:
                cur = con.execute(
                    "INSERT OR IGNORE INTO news(source,tier,category,published_at,title,body,url,fetched_at) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (*r, now),
                )
                n += cur.rowcount
            con.commit()
            return n
        except sqlite3.OperationalError as e:
            last_err = e
            if "locked" not in str(e).lower() and "busy" not in str(e).lower():
                raise
            time.sleep(2 * (attempt + 1))
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
    if last_err:
        raise last_err
    return 0


def load_recent_db_highlights(db_path: Path, hours: int = 6) -> list[dict]:
    if not db_path.exists():
        return []
    cutoff = (datetime.now(CST) - timedelta(hours=hours)).isoformat(timespec="seconds")
    items: list[dict] = []
    con = None
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10)
        rows = con.execute(
            "SELECT source, published_at, title, url FROM news "
            "WHERE id > COALESCE((SELECT MAX(id) - 1800 FROM news), 0) "
            "AND source IN ('新浪7x24','金十数据','财联社','中国新闻网滚动','新闻联播') "
            "AND fetched_at >= ? "
            "AND (title LIKE '%政策%' OR title LIKE '%宏观%' OR title LIKE '%民生%' "
            "OR title LIKE '%关税%' OR title LIKE '%美联储%' OR title LIKE '%央行%' "
            "OR title LIKE '%降息%' OR title LIKE '%LPR%' OR title LIKE '%医保%' "
            "OR title LIKE '%猪肉%' OR title LIKE '%机器人%' OR title LIKE '%芯片%' OR title LIKE '%DeepSeek%') "
            "ORDER BY id DESC LIMIT 120",
            (cutoff,),
        ).fetchall()
        for src, pa, t, u in rows:
            clean = re.sub(r"^\[[^\]]+\]\s*", "", (t or "").strip())
            if not clean or len(clean) < 8:
                continue
            if ("：" in clean[:14] or ":" in clean[:14]) and src != "新闻联播":
                continue
            if any(skip in clean for skip in ("每日市场要闻回顾", "早报", "午评", "收评", "晚报")):
                continue
            items.append({"source": src, "title": clean[:65], "url": u or "", "published_at": pa or "", "heat": 0})
    except Exception:
        pass
    finally:
        if con is not None:
            con.close()
    return items


# ---------------------------------------------------------------------------
# Persistent Hotspot Clustering State Machine (Zero LLM)
# ---------------------------------------------------------------------------
def _norm_text(s: str) -> str:
    s = re.sub(r"^\[[^\]]+\]\s*", "", (s or "").strip())
    s = re.sub(r"^(观点|夜读|言短意长|点击香江|特首述职|天天学习|习言道|讲习所·中国与世界)[｜|]\s*", "", s)
    return re.sub(r"[^\u4e00-\u9fa5A-Za-z0-9]", "", s).lower()


def _bigrams(norm: str) -> set[str]:
    if len(norm) < 2:
        return {norm} if norm else set()
    return {norm[i : i + 2] for i in range(len(norm) - 1)}


def _has_shared_entity(n1: str, n2: str) -> bool:
    if len(n1) < 4 or len(n2) < 4:
        return False
    short, long_s = (n1, n2) if len(n1) <= len(n2) else (n2, n1)
    for i in range(len(short) - 3):
        sub = short[i : i + 4]
        if sub in BOILERPLATE_4:
            continue
        if sub in long_s:
            return True
    return False


def _is_same_topic(n1: str, bg1: set[str], n2: str, bg2: set[str]) -> bool:
    if not n1 or not n2:
        return False
    if n1 == n2 or n1 in n2 or n2 in n1:
        return True
    if bg1 and bg2:
        inter = len(bg1 & bg2)
        union = len(bg1 | bg2)
        if union > 0 and inter / union >= 0.30:
            return True
    return _has_shared_entity(n1, n2)


def _is_topic_relevant(text: str, dynamic_kws: list[str]) -> bool:
    tl = (text or "").lower()
    if any(k.lower() in tl for k in KEEP_KEYWORDS):
        return True
    if any(k.lower() in tl for k in dynamic_kws):
        return True
    return any(w in text for w in POLICY_VOICE_WORDS)


def update_hot_tracker(
    root: Path,
    new_items: list[dict],
    source_stats_delta: dict[str, dict],
    dynamic_kws: list[str],
    now_dt: datetime,
) -> dict:
    tracker_path = root / "meta" / "hot_topics_tracker.json"
    prev_doc = {}
    if tracker_path.exists():
        try:
            prev_doc = json.loads(tracker_path.read_text(encoding="utf-8"))
        except Exception:
            prev_doc = {}

    now_iso = now_dt.isoformat(timespec="seconds")
    cutoff_dt = now_dt - timedelta(hours=72)

    # Retain topics seen in last 72h
    clusters: list[dict] = []
    for c in (prev_doc.get("topics") or []):
        try:
            ls = datetime.fromisoformat(str(c.get("last_seen")).replace("Z", "+00:00"))
            if ls.tzinfo is None:
                ls = ls.replace(tzinfo=CST)
            if ls >= cutoff_dt:
                c["_norm"] = _norm_text(c.get("topic") or "")
                c["_bg"] = _bigrams(c["_norm"])
                clusters.append(c)
        except Exception:
            continue

    seen_in_round: set[str] = set()
    for it in new_items:
        title = strip_html(it.get("title") or "")
        src = str(it.get("source") or "")
        if not title or len(title) < 4:
            continue
        if src not in ("微博热搜", "抖音热榜") and not _is_topic_relevant(title, dynamic_kws):
            continue
        nt = _norm_text(title)
        if len(nt) < 4:
            continue
        bg = _bigrams(nt)
        heat = int(it.get("heat") or 0)
        url = str(it.get("url") or "")
        pa = str(it.get("published_at") or now_iso)

        matched = None
        for c in clusters:
            if _is_same_topic(nt, bg, c["_norm"], c["_bg"]):
                matched = c
                break

        if matched is None:
            cid = hashlib.md5(nt[:24].encode("utf-8")).hexdigest()[:10]
            matched = {
                "id": cid,
                "topic": title[:65],
                "first_seen": now_iso,
                "last_seen": now_iso,
                "persist_hours": 0.0,
                "appear_count": 1,
                "sources": [src],
                "source_count": 1,
                "max_heat": heat,
                "has_official_media": src in OFFICIAL_SOURCES,
                "has_policy_voice": any(w in title for w in POLICY_VOICE_WORDS),
                "samples": [{"source": src, "title": title[:80], "url": url, "at": pa}],
                "_norm": nt,
                "_bg": bg,
            }
            clusters.append(matched)
            seen_in_round.add(cid)
        else:
            cid = matched["id"]
            if cid not in seen_in_round:
                matched["appear_count"] = int(matched.get("appear_count") or 1) + 1
                seen_in_round.add(cid)
            matched["last_seen"] = now_iso
            srcs = list(dict.fromkeys((matched.get("sources") or []) + [src]))
            matched["sources"] = srcs
            matched["source_count"] = len(srcs)
            matched["max_heat"] = max(int(matched.get("max_heat") or 0), heat)
            if src in OFFICIAL_SOURCES:
                matched["has_official_media"] = True
            if any(w in title for w in POLICY_VOICE_WORDS):
                matched["has_policy_voice"] = True
            # Prefer concise authoritative title if current is short social tag and new is official headline
            if src in OFFICIAL_SOURCES and len(matched.get("topic") or "") < 12 and 12 <= len(title) <= 50:
                matched["topic"] = title[:65]
                matched["_norm"] = _norm_text(matched["topic"])
                matched["_bg"] = _bigrams(matched["_norm"])
            samples = matched.get("samples") or []
            sample_keys = {(s.get("source"), s.get("title")) for s in samples}
            if (src, title[:80]) not in sample_keys and len(samples) < 5:
                samples.append({"source": src, "title": title[:80], "url": url, "at": pa})
                matched["samples"] = samples

    # Recompute persistence, status & hot_score
    final_topics: list[dict] = []
    for c in clusters:
        c.pop("_norm", None)
        c.pop("_bg", None)
        try:
            fs = datetime.fromisoformat(str(c["first_seen"]).replace("Z", "+00:00"))
            ls = datetime.fromisoformat(str(c["last_seen"]).replace("Z", "+00:00"))
            if fs.tzinfo is None:
                fs = fs.replace(tzinfo=CST)
            if ls.tzinfo is None:
                ls = ls.replace(tzinfo=CST)
            ph = round(max(0.0, (ls - fs).total_seconds() / 3600.0), 1)
            age_h = max(0.0, (now_dt - ls).total_seconds() / 3600.0)
        except Exception:
            ph, age_h = 0.0, 0.0
        c["persist_hours"] = ph
        sc = int(c.get("source_count") or 1)
        ac = int(c.get("appear_count") or 1)
        has_off = bool(c.get("has_official_media"))
        has_pol = bool(c.get("has_policy_voice"))
        heat = int(c.get("max_heat") or 0)
        c["is_persistent"] = bool(ac >= 2 or sc >= 2 or ph >= 1.5)

        if has_off and has_pol:
            c["status"] = "官媒定调"
        elif sc >= 2:
            c["status"] = "跨端共振"
        elif ac >= 2 or ph >= 1.5:
            c["status"] = "持续发酵"
        else:
            c["status"] = "新发热点"

        heat_pts = min(6.0, heat / 2_000_000.0) if heat > 0 else 0.0
        recency_penalty = min(8.0, age_h * 0.25)
        score = (
            sc * 4.0
            + min(ac, 8) * 1.2
            + (3.5 if has_off else 0.0)
            + (2.5 if has_pol else 0.0)
            + min(ph, 24.0) * 0.2
            + heat_pts
            - recency_penalty
        )
        c["hot_score"] = round(max(0.0, score), 1)
        final_topics.append(c)

    final_topics.sort(key=lambda x: (1 if x.get("is_persistent") else 0, x.get("hot_score") or 0, x.get("max_heat") or 0), reverse=True)
    # Keep top 40 tracked clusters for history continuity
    final_topics = final_topics[:40]

    merged_stats = dict(prev_doc.get("source_stats") or {})
    merged_stats.update(source_stats_delta)

    out = {
        "updated_at": now_iso,
        "retention_hours": 72,
        "persistent_count": sum(1 for x in final_topics if x.get("is_persistent")),
        "source_stats": merged_stats,
        "topics": final_topics,
    }
    tracker_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = tracker_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(tracker_path)
    return out


def _alarm_handler(signum, frame):
    raise TimeoutError("ingest_hot_media exceeded hard 100s deadline")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
    ap.add_argument("--mode", choices=["fast", "frontpage", "all"], default="all")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()

    root = Path(args.root)
    db_path = root / "db" / "market.sqlite"
    if (root / "meta" / "_locks" / "PAUSE_ALL").exists():
        if not args.quiet:
            print("PAUSED: skipping ingest_hot_media", flush=True)
        return 0

    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm_handler)
        signal.alarm(100)

    now_dt = datetime.now(CST)
    now_iso = now_dt.isoformat(timespec="seconds")
    dynamic_kws = load_dynamic_watchlist_kws(root)

    tasks: list[tuple[str, callable]] = []
    if args.mode in ("fast", "all"):
        tasks.extend([
            ("微博热搜", lambda: fetch_weibo_hot(dynamic_kws)),
            ("抖音热榜", lambda: fetch_douyin_hot(dynamic_kws)),
            ("财联社", fetch_cls_telegraph),
        ])
    if args.mode in ("frontpage", "all"):
        tasks.extend([
            ("新华网", fetch_xinhua),
            ("澎湃新闻", fetch_thepaper),
            ("凤凰财经", fetch_ifeng_finance),
            ("香港文汇报", fetch_wenweipo),
            ("环球网", fetch_huanqiu_cn),
        ])

    all_rows: list[tuple] = []
    cluster_items: list[dict] = []
    source_stats_delta: dict[str, dict] = {}
    ok_sources = 0

    for src_name, fn in tasks:
        try:
            rows, citems, raw_cnt = fn()
            inserted = upsert_news(db_path, rows) if rows else 0
            all_rows.extend(rows)
            cluster_items.extend(citems)
            ok_sources += 1
            source_stats_delta[src_name] = {
                "ok": True,
                "raw": raw_cnt,
                "kept": len(rows),
                "inserted": inserted,
                "updated_at": now_iso,
                "freq": SOURCE_FREQ_META.get(src_name, ""),
            }
            if not args.quiet:
                print(f"[{src_name}] raw={raw_cnt} kept={len(rows)} new={inserted}", flush=True)
        except Exception as e:
            source_stats_delta[src_name] = {
                "ok": False,
                "error": str(e)[:120],
                "updated_at": now_iso,
                "freq": SOURCE_FREQ_META.get(src_name, ""),
            }
            print(f"[{src_name}] ERROR {e}", file=sys.stderr, flush=True)

    # Fold in recent fast-wire highlights from SQLite for cross-platform resonance
    cluster_items.extend(load_recent_db_highlights(db_path, hours=6))
    tracker = update_hot_tracker(root, cluster_items, source_stats_delta, dynamic_kws, now_dt)

    if not args.quiet:
        print(
            f"DONE mode={args.mode} ok_sources={ok_sources}/{len(tasks)} "
            f"kept={len(all_rows)} tracked={len(tracker['topics'])} persistent={tracker['persistent_count']}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
