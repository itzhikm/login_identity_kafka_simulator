# Simulator Spec for Claude Code

## Overview
Build a Kafka event simulator that generates realistic login events for a security identity monitoring system. The simulator produces events to 3 Kafka topics representing 3 different systems.

---

## Project Structure
```
simulator/
├── Dockerfile
├── requirements.txt
└── main.py
    ├── generate_users()
    ├── generate_events()
    ├── get_ip_for_session()
    └── produce_to_kafka()
```

---

## Data Models

```python
@dataclass
class User:
    id:       int
    home_ip:  str      # unique IP per user
    uses_vpn: bool     # 20% of users share a common VPN IP

@dataclass
class LoginEvent:
    email:  str        # format: user_{id}@{system}  e.g. user_5@1
    ts:     datetime   # event time
    ip:     str
```

---

## Generation Rules

### Users
- Generate 50 users
- 20% use VPN → shared IP `10.0.0.1`
- 80% have a unique home IP `10.1.{i//255}.{i%255}`
- Each user has one identity per system: `user_{id}@1`, `user_{id}@2`, `user_{id}@3`

### Sessions
- Each user generates 1–5 sessions per day
- Session time is random between `08:00–22:00`
- Each session connects to 1–3 systems (random sample)
- Time gap between systems within same session: `0–120 seconds`
- 10% chance of IP change per session (simulates different location)

### Edge Cases to Cover
```
✓ Normal user       – unique IP, multiple systems, small delay
✓ VPN user          – shared IP → low confidence score
✓ IP change         – same user, different IP → link not detected
✓ Midnight crossing – session starts at 23:55
✓ Late arrival      – system_3 events arrive past watermark
✓ Negative case     – two different users on same VPN IP
```

---

## Kafka Configuration

### Topics
```
system_1  →  5 partitions
system_2  →  5 partitions
system_3  →  5 partitions
```
### Environment Variables
```
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

```
### Message Format
```python
# key   = email encoded as UTF-8 string
# value = JSON
{
    "email": "user_5@1",
    "ts":    "2026-04-27T08:10:00",   # event time (ISO 8601)
    "ip":    "10.1.1.15"
}
```

---

## Delay Profiles

```python
DELAY_PROFILE = {
    "system_1": {"mean": 2,  "std": 1},    # small delay
    "system_2": {"mean": 10, "std": 5},    # medium delay
    "system_3": {"mean": 25, "std": 15},   # large delay → late arrivals
}

# Each partition adds extra delay: partition_number * randint(1, 3) minutes
# Message send time = event_time + delay
# ts field in payload always reflects original event time
```

---

## CLI Interface

```bash
# Single day run
python main.py --date 2026-04-27

# Continuous mode – generates events in real time
python main.py --mode continuous
```

---

## Environment Variables

```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
```

---

## Implementation Notes

- Use `confluent-kafka` library
- Partition is determined by Kafka's default partitioner on the message key (email)
- In continuous mode, produce events with real-time delays using `time.sleep()`
- Use `random.gauss()` for delay generation, floor at 0 (no negative delays)
- Log each produced message: `topic | partition | email | event_ts | send_ts`

---

## requirements.txt
```
confluent-kafka==2.3.0
```

---
