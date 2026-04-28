import argparse
import binascii
import heapq
import json
import logging
import os
import random
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta
from typing import List, Tuple

from confluent_kafka import Producer

NUM_USERS = 50
VPN_RATIO = 0.20
SHARED_VPN_IP = "10.0.0.1"

SYSTEMS = [s.strip() for s in os.environ.get("SYSTEMS", "system_1,system_2,system_3").split(",") if s.strip()]
NUM_PARTITIONS = int(os.environ.get("NUM_PARTITIONS", "5"))

DELAY_PROFILE = {
    "system_1": {"mean": 2,  "std": 1},
    "system_2": {"mean": 10, "std": 5},
    "system_3": {"mean": 25, "std": 15},
}

MIN_SESSIONS_PER_DAY = 1
MAX_SESSIONS_PER_DAY = 5
MIN_SYSTEMS_PER_SESSION = 1
MAX_SYSTEMS_PER_SESSION = 3
MAX_INTRA_SESSION_GAP_S = 120
IP_CHANGE_PROB = 0.10

# Probability a session starts at 23:30-23:59 so the midnight-crossing edge case
# (listed in simulator_spec.md) actually fires; sessions otherwise live in 08:00-22:00.
LATE_SESSION_PROB = 0.03


@dataclass
class User:
    id: int
    home_ip: str
    uses_vpn: bool


@dataclass
class LoginEvent:
    email: str
    ts: datetime
    ip: str


def generate_users(n: int = NUM_USERS) -> List[User]:
    users = []
    for i in range(n):
        uses_vpn = random.random() < VPN_RATIO
        home_ip = SHARED_VPN_IP if uses_vpn else f"10.1.{i // 255}.{i % 255}"
        users.append(User(id=i, home_ip=home_ip, uses_vpn=uses_vpn))
    return users


def get_ip_for_session(user: User) -> str:
    if random.random() < IP_CHANGE_PROB:
        return f"10.99.{random.randint(0, 254)}.{random.randint(0, 254)}"
    return user.home_ip


def _pick_session_start(day: date) -> datetime:
    if random.random() < LATE_SESSION_PROB:
        hour = 23
        minute = random.randint(30, 59)
    else:
        total_minutes = random.randint(8 * 60, 22 * 60 - 1)
        hour, minute = divmod(total_minutes, 60)
    second = random.randint(0, 59)
    return datetime.combine(day, dtime(hour, minute, second))


def generate_events(users: List[User], day: date) -> List[Tuple[LoginEvent, str]]:
    events: List[Tuple[LoginEvent, str]] = []
    for user in users:
        n_sessions = random.randint(MIN_SESSIONS_PER_DAY, MAX_SESSIONS_PER_DAY)
        for _ in range(n_sessions):
            ip = get_ip_for_session(user)
            event_time = _pick_session_start(day)
            n_systems = random.randint(MIN_SYSTEMS_PER_SESSION, MAX_SYSTEMS_PER_SESSION)
            for system in random.sample(SYSTEMS, n_systems):
                email = f"user_{user.id}@{system[-1]}"
                events.append((LoginEvent(email=email, ts=event_time, ip=ip), system))
                event_time = event_time + timedelta(seconds=random.randint(0, MAX_INTRA_SESSION_GAP_S))
    return events


def get_partition(key: str, num_partitions: int) -> int:
    # Mirrors librdkafka's `consistent` partitioner used by default for keyed messages.
    crc = binascii.crc32(key.encode("utf-8")) & 0x7fffffff
    return crc % num_partitions


def compute_delay(system: str, partition: int) -> timedelta:
    profile = DELAY_PROFILE[system]
    base_min = max(0.0, random.gauss(profile["mean"], profile["std"]))
    extra_min = partition * random.randint(1, 3)
    return timedelta(minutes=base_min + extra_min)


def produce_to_kafka(
    producer: Producer,
    event: LoginEvent,
    system: str,
    partition: int,
    send_ts: datetime,
    logger: logging.Logger,
) -> None:
    payload = json.dumps({
        "email": event.email,
        "ts": event.ts.isoformat(),
        "ip": event.ip,
    }).encode("utf-8")
    producer.produce(
        topic=system,
        key=event.email.encode("utf-8"),
        value=payload,
    )
    producer.poll(0)
    logger.info(
        "%s | %d | %s | %s | %s",
        system, partition, event.email, event.ts.isoformat(), send_ts.isoformat(),
    )


def _schedule_day(users: List[User], day: date, seq_start: int):
    scheduled = []
    seq = seq_start
    for event, system in generate_events(users, day):
        partition = get_partition(event.email, NUM_PARTITIONS)
        send_ts = event.ts + compute_delay(system, partition)
        scheduled.append((send_ts, seq, event, system, partition))
        seq += 1
    return scheduled, seq


def run_batch(producer: Producer, users: List[User], day: date, logger: logging.Logger) -> None:
    scheduled, _ = _schedule_day(users, day, 0)
    scheduled.sort(key=lambda item: item[0])
    for send_ts, _, event, system, partition in scheduled:
        produce_to_kafka(producer, event, system, partition, send_ts, logger)
    producer.flush()


def run_continuous(producer: Producer, users: List[User], logger: logging.Logger) -> None:
    pending: List[Tuple[datetime, int, LoginEvent, str, int]] = []
    seq = 0
    last_day_scheduled: date = None

    while True:
        now = datetime.now()
        today = now.date()
        target_day = None
        if last_day_scheduled is None:
            target_day = today
        elif today > last_day_scheduled:
            target_day = last_day_scheduled + timedelta(days=1)

        if target_day is not None:
            day_events, seq = _schedule_day(users, target_day, seq)
            for item in day_events:
                if item[0] >= now:
                    heapq.heappush(pending, item)
            last_day_scheduled = target_day

        if not pending:
            time.sleep(5)
            continue

        next_send_ts = pending[0][0]
        now = datetime.now()
        if next_send_ts > now:
            time.sleep(min((next_send_ts - now).total_seconds(), 30))
            continue

        _, _, event, system, partition = heapq.heappop(pending)
        produce_to_kafka(producer, event, system, partition, next_send_ts, logger)
        producer.poll(0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Login identity Kafka simulator")
    parser.add_argument("--date", help="YYYY-MM-DD; produce a single day's events")
    parser.add_argument("--mode", choices=["continuous"], help="continuous real-time emission")
    args = parser.parse_args()

    if not args.date and args.mode != "continuous":
        parser.error("provide either --date YYYY-MM-DD or --mode continuous")

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logger = logging.getLogger("simulator")

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "partitioner": "consistent_random",
    })

    users = generate_users()

    try:
        if args.mode == "continuous":
            run_continuous(producer, users, logger)
        else:
            day = datetime.strptime(args.date, "%Y-%m-%d").date()
            run_batch(producer, users, day, logger)
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
