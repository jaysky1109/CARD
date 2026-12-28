# -*- coding: utf-8 -*-
"""Initialize SQLite schema for E:\\Stock."""
from __future__ import annotations

import sqlite3
from pathlib import Path


from stock_root import get_root

ROOT = get_root()
DB = ROOT / "db" / "market.sqlite"
DB.parent.mkdir(parents=True, exist_ok=True)

SCHEMA = """
CREATE TABLE IF NOT EXISTS news(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  source TEXT NOT NULL,
  tier TEXT,
  category TEXT,
  published_at TEXT,
  title TEXT,
  body TEXT,
  url TEXT,
  fetched_at TEXT,
  UNIQUE(source, url, title, published_at)
);
CREATE TABLE IF NOT EXISTS bars_daily(
  market TEXT NOT NULL,
  symbol TEXT NOT NULL,
  date TEXT NOT NULL,
  open REAL, high REAL, low REAL, close REAL,
  volume REAL, amount REAL,
  adj_close REAL,
  source TEXT,
  PRIMARY KEY(market, symbol, date)
);
CREATE TABLE IF NOT EXISTS series_daily(
  series TEXT NOT NULL,
  date TEXT NOT NULL,
  value REAL,
  meta TEXT,
  source TEXT,
  PRIMARY KEY(series, date)
);
CREATE TABLE IF NOT EXISTS ingest_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job TEXT,
  started_at TEXT,
  finished_at TEXT,
  ok INTEGER,
  detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_news_pub ON news(published_at);
CREATE INDEX IF NOT EXISTS idx_bars_sym ON bars_daily(symbol, date);
"""


def main() -> None:
    con = sqlite3.connect(DB)
    con.executescript(SCHEMA)
    con.commit()
    con.close()
    print("DB ready", DB)


if __name__ == "__main__":
    main()
