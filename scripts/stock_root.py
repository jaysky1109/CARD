# -*- coding: utf-8 -*-
"""Resolve Stock data root for Windows (E:\\Stock) and fnOS (/vol1/1000/Stock)."""
from __future__ import annotations

import os
from pathlib import Path


def get_root() -> Path:
    env = os.environ.get("STOCK_ROOT", "").strip()
    if env:
        return Path(env)
    if os.name == "nt":
        return Path(r"E:\Stock")
    return Path("/vol1/1000/Stock")
