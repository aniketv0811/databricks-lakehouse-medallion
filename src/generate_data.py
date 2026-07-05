"""
Synthetic data generator for the Gaming Lakehouse.

Produces two kinds of source data that mirror a real gaming backend:

1. Gameplay EVENTS (fact source) - high volume, append-only, messy:
   login / logout / purchase / level_up / match_start / match_end.
   Deliberately injects a small fraction of "bad" records (nulls, bad enums,
   negative amounts, malformed timestamps) so the Data Quality layer has
   something to catch.

2. PLAYER dimension snapshots (SCD source) - a slowly changing feed where a
   player's country / subscription_tier / username change over time. This is
   what the SCD Type 2 logic in the silver layer consumes.

Writing to JSON keeps the "raw" layer realistic (semi-structured, schema drift
possible) and lets the bronze layer demonstrate schema-on-read + ingestion
metadata.
"""

import json
import os
import random
import uuid
from datetime import datetime, timedelta

from conf import config

random.seed(42)  # reproducible output for tests / demos

COUNTRIES = ["IN", "US", "BR", "ID", "PH", "GB", "DE"]
TIERS = ["free", "silver", "gold", "platinum"]


def _rand_ts(day: datetime) -> str:
    """Random timestamp within a given day."""
    return (day + timedelta(seconds=random.randint(0, 86399))).strftime("%Y-%m-%d %H:%M:%S")


def generate_events(n: int, day: datetime, player_ids, bad_ratio: float = 0.03):
    """Generate n gameplay events for a given day, with a fraction of bad rows."""
    events = []
    for _ in range(n):
        pid = random.choice(player_ids)
        etype = random.choice(config.VALID_EVENT_TYPES)
        rec = {
            "event_id": str(uuid.uuid4()),
            "player_id": pid,
            "event_type": etype,
            "platform": random.choice(config.VALID_PLATFORMS),
            "event_ts": _rand_ts(day),
            "session_id": str(uuid.uuid4())[:8],
            "amount_usd": round(random.uniform(0.99, 99.99), 2) if etype == "purchase" else 0.0,
            "country": random.choice(COUNTRIES),
        }

        # Inject bad records so the DQ layer has work to do.
        if random.random() < bad_ratio:
            corruption = random.choice(["null_player", "bad_enum", "neg_amount", "bad_ts"])
            if corruption == "null_player":
                rec["player_id"] = None
            elif corruption == "bad_enum":
                rec["event_type"] = "teleport"  # not a valid event type
            elif corruption == "neg_amount":
                rec["amount_usd"] = -5.0
            elif corruption == "bad_ts":
                rec["event_ts"] = "not-a-timestamp"

        events.append(rec)
    return events


def generate_player_snapshot(player_ids, day: datetime, churn: float = 0.15):
    """
    Generate a player-dimension snapshot for a day.

    On the first day every player is 'new'. On later days a fraction of players
    have an attribute change (tier upgrade, country move, username edit) which is
    exactly what drives SCD Type 2 history.
    """
    snapshot = []
    for pid in player_ids:
        snapshot.append({
            "player_id": pid,
            "username": f"user_{pid}",
            "country": random.choice(COUNTRIES),
            "subscription_tier": random.choice(TIERS),
            "snapshot_date": day.strftime("%Y-%m-%d"),
        })
    # Randomly mutate a subset to simulate change-over-time
    for rec in snapshot:
        if random.random() < churn:
            rec["subscription_tier"] = random.choice(TIERS)
            rec["country"] = random.choice(COUNTRIES)
    return snapshot


def _write_json(path: str, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def main(num_players: int = 500, num_days: int = 3, events_per_day: int = 5000):
    player_ids = [f"P{str(i).zfill(5)}" for i in range(num_players)]
    start = datetime(2026, 6, 1)

    for d in range(num_days):
        day = start + timedelta(days=d)
        ds = day.strftime("%Y-%m-%d")

        events = generate_events(events_per_day, day, player_ids)
        _write_json(f"{config.RAW_PATH}/events/dt={ds}/events.json", events)

        snap = generate_player_snapshot(player_ids, day)
        _write_json(f"{config.RAW_PATH}/players/dt={ds}/players.json", snap)

        print(f"[gen] {ds}: {len(events)} events, {len(snap)} player records")

    print(f"[gen] raw data written under {config.RAW_PATH}")


if __name__ == "__main__":
    main()
