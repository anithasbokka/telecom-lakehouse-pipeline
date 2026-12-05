"""Synthetic raw files for a fictional carrier, with known defects injected.

Everything is derived from a seed, so the same call always writes the same
files. Each batch also gets a manifest of what was injected, which the tests
use as the expected answer.
"""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

PLANS = [
    ("PLN-ESS", "Essentials", "35.00", "5"),
    ("PLN-PLUS", "Plus", "55.00", "25"),
    ("PLN-MAX", "Max", "75.00", "100"),
    ("PLN-BIZ", "Business", "95.00", "200"),
]
STATES = ["NJ", "NY", "PA", "TX", "CA", "IL", "MO", "WA"]
USAGE_TYPES = ["data_mb", "voice_min", "sms"]


def _write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def generate(raw_root: str | Path, batch_dates: list[str], subscribers: int = 200, seed: int = 7) -> dict[str, dict]:
    """Write raw files for each batch date, in order. Returns the manifest per batch."""
    if batch_dates != sorted(batch_dates):
        raise ValueError("batch_dates must be in ascending order")
    raw = Path(raw_root)
    rng = random.Random(seed)
    _write_csv(raw / "plans" / "plans.csv", ["plan_id", "plan_name", "monthly_fee", "data_allowance_gb"], [list(p) for p in PLANS])

    first_day = date.fromisoformat(batch_dates[0])
    state: dict[str, dict] = {}
    next_id = 1

    def add_subscriber(activated: date) -> None:
        nonlocal next_id
        subscriber_id = f"SUB-{next_id:06d}"
        next_id += 1
        state[subscriber_id] = {
            "plan_id": rng.choice(PLANS)[0],
            "state": rng.choice(STATES),
            "status": "active",
            "activation_date": activated.isoformat(),
        }

    for _ in range(subscribers):
        add_subscriber(first_day - timedelta(days=rng.randint(1, 900)))

    manifests: dict[str, dict] = {}
    for batch_index, batch_date in enumerate(batch_dates):
        day = date.fromisoformat(batch_date)
        changed: list[str] = []
        new: list[str] = []
        if batch_index > 0:
            for subscriber_id in rng.sample(sorted(state), k=max(1, len(state) // 10)):
                current = state[subscriber_id]["plan_id"]
                state[subscriber_id]["plan_id"] = rng.choice([p[0] for p in PLANS if p[0] != current])
                changed.append(subscriber_id)
            for _ in range(5):
                add_subscriber(day)
                new.append(f"SUB-{next_id - 1:06d}")

        partition = f"batch_date={batch_date}"
        _write_csv(
            raw / "subscribers" / partition / "subscribers.csv",
            ["subscriber_id", "plan_id", "state", "status", "activation_date"],
            [[sid, s["plan_id"], s["state"], s["status"], s["activation_date"]] for sid, s in sorted(state.items())],
        )

        # Usage events: one JSON object per line.
        events: list[dict] = []
        ids = sorted(state)
        for n in range(len(ids) * 3):
            moment = datetime.combine(day, time(0), tzinfo=timezone.utc) + timedelta(seconds=rng.randint(0, 86399))
            events.append(
                {
                    "event_id": f"EVT-{batch_date}-{n:06d}",
                    "subscriber_id": rng.choice(ids),
                    "event_ts": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "usage_type": rng.choice(USAGE_TYPES),
                    "quantity": f"{rng.uniform(0.5, 500):.3f}",
                }
            )
        valid_usage = len(events)
        events += [dict(e) for e in events[:3]]  # exact duplicates
        defects = [
            ("missing_subscriber_id", {"subscriber_id": None}),
            ("missing_subscriber_id", {"subscriber_id": None}),
            ("invalid_quantity", {"quantity": "-12.000"}),
            ("invalid_quantity", {"quantity": "n/a"}),
            ("invalid_usage_type", {"usage_type": "roaming"}),
            ("unknown_subscriber", {"subscriber_id": "SUB-999999"}),
        ]
        usage_rejects: dict[str, int] = {}
        for n, (reason, override) in enumerate(defects):
            events.append({**events[10 + n], "event_id": f"EVT-{batch_date}-BAD{n}", **override})
            usage_rejects[reason] = usage_rejects.get(reason, 0) + 1
        rng.shuffle(events)
        usage_path = raw / "usage" / partition / "usage.jsonl"
        usage_path.parent.mkdir(parents=True, exist_ok=True)
        usage_path.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

        # Invoices: one per subscriber, amount is the plan fee plus a small overage.
        fees = {p[0]: p[2] for p in PLANS}
        invoices = []
        total_cents = 0
        for n, subscriber_id in enumerate(ids):
            cents = int(round(float(fees[state[subscriber_id]["plan_id"]]) * 100)) + rng.randint(0, 2500)
            total_cents += cents
            invoices.append([f"INV-{batch_date}-{n:06d}", subscriber_id, batch_date, f"{cents / 100:.2f}"])
        valid_invoices = len(invoices)
        invoices.append(list(invoices[0]))  # duplicate invoice
        invoices.append([f"INV-{batch_date}-BAD0", ids[0], batch_date, "12,50"])
        invoices.append([f"INV-{batch_date}-BAD1", "SUB-999999", batch_date, "40.00"])
        rng.shuffle(invoices)
        _write_csv(raw / "invoices" / partition / "invoices.csv", ["invoice_id", "subscriber_id", "bill_date", "amount"], invoices)

        manifest = {
            "batch_date": batch_date,
            "subscribers": len(state),
            "plan_changes": sorted(changed),
            "new_subscribers": sorted(new),
            "usage": {"raw_rows": len(events), "valid": valid_usage, "duplicates": 3, "rejects": usage_rejects},
            "invoices": {
                "raw_rows": len(invoices),
                "valid": valid_invoices,
                "duplicates": 1,
                "rejects": {"invalid_amount": 1, "unknown_subscriber": 1},
                "valid_amount_total": f"{total_cents / 100:.2f}",
            },
        }
        manifest_path = raw / "_manifest" / f"{batch_date}.json"
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        manifests[batch_date] = manifest
    return manifests
