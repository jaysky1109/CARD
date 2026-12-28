# -*- coding: utf-8 -*-
"""Independent Watchdog for Stock NAS pipeline.

Runs every 10 minutes via cron WITHOUT acquiring stock_global.lock.
Responsibilities:
  1. Detect & kill runaway/hung jobs holding locks longer than per-job MAX_RUNTIME_SEC.
  2. Clear dead/stale locks so subsequent jobs never block indefinitely.
  3. Auto-pause a job (write meta/_dead_letter/PAUSE_<job>) if watchdog kills it >=2 times in 24h.
  4. Respect global pause switch: meta/_locks/PAUSE_ALL.
  5. Write meta/watchdog_status.json for transparent health monitoring.

Manual pause/resume:
  Pause ALL jobs:       touch ${STOCK_ROOT:-./data}/meta/_locks/PAUSE_ALL
  Resume ALL jobs:      rm -f ${STOCK_ROOT:-./data}/meta/_locks/PAUSE_ALL
  Pause one job:        touch ${STOCK_ROOT:-./data}/meta/_dead_letter/PAUSE_<job>
  Resume one job:       rm -f ${STOCK_ROOT:-./data}/meta/_dead_letter/PAUSE_<job>
"""
from __future__ import annotations

import json
import os
import signal
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(os.environ.get("STOCK_ROOT") or "${STOCK_ROOT:-./data}")
LOCKDIR = ROOT / "meta" / "_locks"
DEAD = ROOT / "meta" / "_dead_letter"
RUNLOG = ROOT / "meta" / "_runlogs"
STATUS_FILE = ROOT / "meta" / "watchdog_status.json"
PAUSE_ALL_FLAG = LOCKDIR / "PAUSE_ALL"

# Per-job maximum allowed lock hold time (seconds). Exceeding this = hung/runaway -> TERM -> KILL.
DEFAULT_MAX_SEC = 5400  # 90 min
JOB_MAX_SEC: dict[str, int] = {
    "futures_snap": 300,           # 5 min
    "basket_watch": 600,           # 10 min
    "jc_watch": 600,               # 10 min
    "dual_check": 1500,            # 25 min
    "catchup_dual": 1500,          # 25 min
    "overlap_alert": 1200,         # 20 min
    "light_slot_markets": 1800,    # 30 min
    "light_slot_news": 1800,       # 30 min
    "catchup_light": 1800,         # 30 min
    "taxonomy": 1800,              # 30 min
    "manifest_taxonomy": 900,      # 15 min
    "manifest_after_ashare": 900,  # 15 min
    "manifest_after_rebuild": 900, # 15 min
    "dsa_watchlist": 1800,         # 30 min
    "dsa_company_docs": 2700,      # 45 min
    "dsa_etf_ratio": 1200,         # 20 min
    "backup_db": 2700,             # 45 min
    "ashare_full": 5400,           # 90 min (incremental --days 10)
    "ashare_catchup_20d": 7200,    # 2 h
    "global_topup": 7200,          # 2 h
    "ashare_full_rebuild": 25200,  # 7 h (weekend only)
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _pid_alive(pid: int | None) -> bool:
    if not pid or pid <= 1:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except Exception:
        return False


def _kill_pid(pid: int) -> str:
    try:
        os.kill(pid, signal.SIGTERM)
        time.sleep(3)
        if _pid_alive(pid):
            os.kill(pid, signal.SIGKILL)
            return "SIGKILL"
        return "SIGTERM"
    except ProcessLookupError:
        return "ALREADY_DEAD"
    except Exception as e:
        return f"KILL_ERR:{e}"


def _notify(title: str, body: str, level: str = "warn") -> None:
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from notify_feishu import send_feishu_dedup

        send_feishu_dedup(title, body, level)
    except Exception as e:
        print(f"[watchdog-notify-skip] {e}", flush=True)


def _load_env_file() -> None:
    secrets = ROOT / ".secrets" / "env"
    if not secrets.exists():
        return
    for line in secrets.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def _read_loadavg() -> float | None:
    try:
        return float(Path("/proc/loadavg").read_text(encoding="utf-8").split()[0])
    except Exception:
        return None


def main() -> int:
    _load_env_file()
    LOCKDIR.mkdir(parents=True, exist_ok=True)
    DEAD.mkdir(parents=True, exist_ok=True)
    RUNLOG.mkdir(parents=True, exist_ok=True)

    now_ts = time.time()
    day = datetime.now().strftime("%Y%m%d")
    report: dict = {
        "at": _now(),
        "root": str(ROOT),
        "paused_all": PAUSE_ALL_FLAG.exists(),
        "load1": _read_loadavg(),
        "active_locks": [],
        "actions": [],
        "paused_jobs": [p.name.replace("PAUSE_", "") for p in sorted(DEAD.glob("PAUSE_*"))],
    }

    for lock in sorted(LOCKDIR.glob("*.lock")):
        lock_name = lock.stem
        try:
            meta = json.loads(lock.read_text(encoding="utf-8"))
        except Exception:
            lock.unlink(missing_ok=True)
            report["actions"].append({"kind": "cleared_corrupt_lock", "lock": lock.name})
            continue

        job = str(meta.get("job") or lock_name)
        pid = int(meta.get("pid") or 0)
        started_ts = float(meta.get("started_ts") or now_ts)
        age = max(0, int(now_ts - started_ts))
        alive = _pid_alive(pid)
        max_sec = JOB_MAX_SEC.get(job, DEFAULT_MAX_SEC)
        # For the global lock itself, honor the owning job's max_sec
        if lock_name == "stock_global":
            max_sec = JOB_MAX_SEC.get(job, DEFAULT_MAX_SEC)

        info = {
            "lock": lock.name,
            "job": job,
            "pid": pid,
            "alive": alive,
            "age_sec": age,
            "max_sec": max_sec,
            "started_at": meta.get("started_at"),
        }

        if not alive:
            lock.unlink(missing_ok=True)
            action = {"kind": "cleared_dead_lock", **info}
            report["actions"].append(action)
            continue

        if age > max_sec:
            sig = _kill_pid(pid)
            lock.unlink(missing_ok=True)
            wd_rec = DEAD / f"{day}_{job}_watchdog_kill_{int(now_ts)}.json"
            wd_rec.write_text(
                json.dumps({**info, "signal": sig, "at": _now(), "reason": "WATCHDOG_TIMEOUT"}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            action = {"kind": "killed_runaway", "signal": sig, "dead_file": wd_rec.name, **info}
            report["actions"].append(action)
            # Auto-pause if killed >=2 times in the same day
            kills_today = len(list(DEAD.glob(f"{day}_{job}_watchdog_kill_*.json")))
            if kills_today >= 2:
                pf = DEAD / f"PAUSE_{job}"
                pf.write_text(
                    json.dumps({"job": job, "at": _now(), "kills_today": kills_today, "reason": "WATCHDOG_REPEAT_KILL"}, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                report["actions"].append({"kind": "auto_paused", "job": job, "kills_today": kills_today})
            _notify(
                f"[Stock] WATCHDOG KILL {job}",
                f"pid={pid} age={age}s > max={max_sec}s sig={sig} kills_today={kills_today}",
                level="error",
            )
            continue

        report["active_locks"].append(info)

    STATUS_FILE.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    if report["actions"]:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"[{_now()}] watchdog ok | active={len(report['active_locks'])} paused_all={report['paused_all']} load1={report['load1']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
