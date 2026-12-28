#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Official A-share announcements collector via cninfo (巨潮资讯网, no API key needed).

- Fetches official announcements for all CN watchlist stocks (if any).
- Also fetches key market-wide filings (业绩预告/中标/重大合同/回购/增减持/停复牌) from SSE/SZSE.
- Saves structured summary to meta/cninfo_latest.json AND inserts deduplicated rows into SQLite `news`
  table (source='巨潮公告', tier='T1') so the 6-dimension watchlist matcher picks them up automatically.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

CST = timezone(timedelta(hours=8))
ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
META = ROOT / "meta"
DB = ROOT / "db" / "market.sqlite"
WATCHLIST_FILE = META / "dashboard_watchlist.json"
OUT_FILE = META / "cninfo_latest.json"
PAUSE_FLAG = META / "_locks" / "PAUSE_ALL"

CNINFO_QUERY = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
KEY_FILTER_RE = re.compile(r"(中标|重大合同|签署|业绩预告|业绩快报|回购|增持|减持|停牌|复牌|并购|重组|监管|问询|立案|量产|战略合作)")


def _now() -> datetime:
    return datetime.now(CST)


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _strip_html(s: str) -> str:
    return re.sub(r"<[^>]+>", "", s or "").strip()


def _query_cninfo(searchkey: str = "", column: str = "sse", stock: str = "", page_size: int = 15, days: int = 7) -> list[dict]:
    end = _now().strftime("%Y-%m-%d")
    start = (_now() - timedelta(days=days)).strftime("%Y-%m-%d")
    params = {
        "pageNum": 1,
        "pageSize": page_size,
        "column": column,
        "tabName": "fulltext",
        "plate": "",
        "stock": stock,
        "searchkey": searchkey,
        "secid": "",
        "category": "",
        "trade": "",
        "seDate": f"{start}~{end}",
        "sortName": "",
        "sortType": "",
        "isHLtitle": "false",
    }
    req = urllib.request.Request(
        CNINFO_QUERY,
        data=urllib.parse.urlencode(params).encode("utf-8"),
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Referer": "http://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=12) as r:
        doc = json.loads(r.read().decode("utf-8", "replace"))
    anns = doc.get("announcements") or []
    out = []
    for a in anns:
        title = _strip_html(a.get("announcementTitle") or "")
        sec_code = str(a.get("secCode") or "")
        sec_name = str(a.get("secName") or "")
        adj = str(a.get("adjunctUrl") or "")
        ts_ms = a.get("announcementTime")
        pub_at = ""
        if ts_ms:
            try:
                pub_at = datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=CST).isoformat(timespec="seconds")
            except Exception:
                pass
        if not title or not pub_at:
            continue
        url = f"http://static.cninfo.com.cn/{adj}" if adj else ""
        out.append({
            "symbol": sec_code,
            "name": sec_name,
            "title": title,
            "published_at": pub_at,
            "url": url,
            "source": "巨潮公告",
        })
    return out


def _insert_news(items: list[dict]) -> int:
    if not items or not DB.exists():
        return 0
    now_iso = _now().isoformat(timespec="seconds")
    inserted = 0
    for attempt in range(5):
        try:
            con = sqlite3.connect(str(DB), timeout=60)
            try:
                con.execute("PRAGMA journal_mode=WAL")
                con.execute("PRAGMA busy_timeout=60000")
                for it in items:
                    full_title = f"[公告] {it['name']}({it['symbol']})：{it['title']}"
                    exists = con.execute(
                        "SELECT 1 FROM news WHERE url=? OR (source='巨潮公告' AND title=?) LIMIT 1",
                        (it["url"], full_title),
                    ).fetchone()
                    if exists:
                        continue
                    con.execute(
                        "INSERT INTO news (source, tier, category, published_at, title, body, url, fetched_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        ("巨潮公告", "T1", "announcement", it["published_at"], full_title, full_title, it["url"], now_iso),
                    )
                    inserted += 1
                con.commit()
            finally:
                con.close()
            break
        except sqlite3.OperationalError:
            time.sleep(2 * (attempt + 1))
    return inserted


def main() -> int:
    if PAUSE_FLAG.exists():
        print("PAUSED_ALL active, skipping")
        return 0
    collected: list[dict] = []
    seen = set()

    def _add(rows: list[dict], tag: str):
        for r in rows:
            k = (r["symbol"], r["title"])
            if k in seen:
                continue
            seen.add(k)
            r["tag"] = tag
            collected.append(r)

    # 1. Watchlist stock announcements (highest priority)
    wl = []
    if WATCHLIST_FILE.exists():
        try:
            wl = json.loads(WATCHLIST_FILE.read_text(encoding="utf-8")).get("items") or []
        except Exception:
            wl = []
    for wi in wl[:10]:
        if str(wi.get("market") or "CN").upper() != "CN":
            continue
        sym = str(wi.get("symbol") or "").strip()
        col = "sse" if sym.startswith(("6", "9")) else "szse"
        try:
            rows = _query_cninfo(searchkey=sym, column=col, page_size=8, days=14)
            _add([x for x in rows if x["symbol"] == sym], "自选股公告")
        except Exception as e:
            print(f"WL_ERR {sym}: {e}")

    # 2. Key market-wide high-signal announcements (SSE + SZSE)
    for col in ("sse", "szse"):
        for kw in ("中标", "重大合同", "业绩预告", "回购"):
            try:
                rows = _query_cninfo(searchkey=kw, column=col, page_size=12, days=3)
                _add([x for x in rows if KEY_FILTER_RE.search(x["title"])], kw)
            except Exception as e:
                print(f"MKT_ERR {col}/{kw}: {e}")

    collected.sort(key=lambda x: x["published_at"], reverse=True)
    inserted = _insert_news(collected[:60])

    out = {
        "ok": True,
        "updated_at": _now().isoformat(timespec="seconds"),
        "source": "巨潮资讯网 (cninfo.com.cn)",
        "total_fetched": len(collected),
        "db_inserted": inserted,
        "watchlist_hits": sum(1 for x in collected if x.get("tag") == "自选股公告"),
        "items": collected[:30],
    }
    _write_json(OUT_FILE, out)
    print(json.dumps({
        "ok": True,
        "total": len(collected),
        "db_inserted": inserted,
        "wl_hits": out["watchlist_hits"],
        "sample": collected[0]["title"] if collected else None,
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
