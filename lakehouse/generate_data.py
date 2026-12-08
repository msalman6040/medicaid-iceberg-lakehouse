"""Generate daily landing batches of synthetic EVV visit records (JSON Lines).

Each batch_date=YYYY-MM-DD folder holds what the EVV vendor sent that day:
  * visits scheduled that day (most completed, some still in progress, some missed)
  * late corrections for earlier visits (clock-out arrives a day or two later)
  * exact duplicate rows and occasional stale versions (older updated_at)

That mix is what makes the silver MERGE non-trivial: it must keep only the latest
version of each visit, ignore stale and duplicate rows, and be safe to replay.
All IDs are fictional.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

START = date(2026, 10, 27)   # batches straddle Oct/Nov, so refreshes touch two partitions
DAYS = 14
PAYERS = {"MCD-FFS": 0.35, "MLTC-A": 0.40, "MMC-B": 0.25}
RATES = {  # contracted rate per 15-minute unit
    ("MCD-FFS", "T1019"): 6.25, ("MLTC-A", "T1019"): 6.10, ("MMC-B", "T1019"): 6.40,
    ("MCD-FFS", "S5125"): 5.90, ("MLTC-A", "S5125"): 5.75, ("MMC-B", "S5125"): 6.00,
}


def _ts(d: datetime | None) -> str | None:
    return d.strftime("%Y-%m-%dT%H:%M:%S") if d else None


def generate(landing: str | Path = "data/landing", seed: int = 7, days: int = DAYS,
             n_members: int = 60, n_caregivers: int = 30) -> Path:
    rng = random.Random(seed)
    landing = Path(landing)
    landing.mkdir(parents=True, exist_ok=True)

    members = []
    for i in range(1, n_members + 1):
        members.append({
            "member_id": f"M{i:04d}",
            "payer_id": rng.choices(list(PAYERS), weights=list(PAYERS.values()))[0],
            "service_code": rng.choices(["T1019", "S5125"], weights=[0.7, 0.3])[0],
            "caregiver_id": f"C{rng.randint(1, n_caregivers):04d}",
            "start_hour": rng.choice([7, 8, 9, 10, 13, 14]),
            "hours": rng.choice([4, 4, 6, 8]),
        })
    # a few caregivers habitually use manual entry or run late
    manual_prone = {f"C{i:04d}" for i in rng.sample(range(1, n_caregivers + 1), 4)}
    late_prone = {f"C{i:04d}" for i in rng.sample(range(1, n_caregivers + 1), 4)}

    pending: list[tuple[date, dict]] = []   # in-progress visits waiting for a clock-out correction
    for day in range(days):
        d = START + timedelta(days=day)
        batch_time = datetime(d.year, d.month, d.day, 23, 30)
        rows: list[dict] = []

        # corrections for earlier in-progress visits
        still_pending = []
        for due, rec in pending:
            if due <= d:
                fixed = dict(rec)
                ci = datetime.fromisoformat(rec["clock_in"])
                fixed["clock_out"] = _ts(ci + timedelta(minutes=rng.randint(200, 480)))
                fixed["status"] = "completed"
                fixed["updated_at"] = _ts(batch_time - timedelta(minutes=rng.randint(1, 60)))
                rows.append(fixed)
                if rng.random() < 0.3:              # vendor re-sends the old version too (stale)
                    rows.append(dict(rec))
            else:
                still_pending.append((due, rec))
        pending = still_pending

        for m in members:
            if rng.random() > 0.75:
                continue                           # not scheduled today
            sched_start = datetime(d.year, d.month, d.day, m["start_hour"])
            sched_end = sched_start + timedelta(hours=m["hours"])
            cg = m["caregiver_id"]
            rec = {
                "visit_id": f"V{d:%Y%m%d}{m['member_id']}",
                "member_id": m["member_id"], "caregiver_id": cg, "payer_id": m["payer_id"],
                "service_code": m["service_code"],
                "scheduled_start": _ts(sched_start), "scheduled_end": _ts(sched_end),
                "clock_in": None, "clock_out": None,
                "clock_in_method": "manual" if (cg in manual_prone and rng.random() < 0.5) else
                rng.choices(["gps", "telephony"], weights=[0.8, 0.2])[0],
                "status": "completed",
                "updated_at": _ts(batch_time - timedelta(minutes=rng.randint(61, 600))),
            }
            r = rng.random()
            if r < 0.03:
                rec.update(status="missed", clock_in_method=None)
            else:
                late = rng.randint(16, 50) if (cg in late_prone and rng.random() < 0.6) else rng.randint(-10, 12)
                ci = sched_start + timedelta(minutes=late)
                rec["clock_in"] = _ts(ci)
                if r < 0.11:
                    rec["status"] = "in_progress"     # clock-out not received yet
                    pending.append((d + timedelta(days=rng.choice([1, 2])), dict(rec)))
                else:
                    rec["clock_out"] = _ts(sched_end + timedelta(minutes=rng.randint(-20, 10)))
            rows.append(rec)
            if rng.random() < 0.02:
                rows.append(dict(rec))                # exact duplicate

        out = landing / f"batch_date={d.isoformat()}"
        out.mkdir(parents=True, exist_ok=True)
        with (out / "visits.jsonl").open("w") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")

    with (landing / "rates.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["payer_id", "service_code", "rate_per_unit"])
        for (p, c), v in sorted(RATES.items()):
            w.writerow([p, c, f"{v:.2f}"])
    return landing


def batch_dates(landing: str | Path) -> list[str]:
    return sorted(p.name.split("=", 1)[1] for p in Path(landing).glob("batch_date=*") if p.is_dir())


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", default="data/landing")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    print(generate(a.landing, a.seed))
