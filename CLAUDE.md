# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository Status

Greenfield project. The repo currently contains only `simulator_spec.md` — no source code exists yet. `simulator_spec.md` is the authoritative spec; read it before writing or modifying simulator code. When the spec and code disagree, ask the user which to update rather than silently drifting.

## What This Will Be

A Python Kafka event simulator that produces synthetic login events for a security identity monitoring system. Events are emitted to three topics (`system_1`, `system_2`, `system_3`), each with 5 partitions, modeling three independent identity systems for the same population of users.

Planned layout (per spec):
```
simulator/
├── Dockerfile
├── requirements.txt
└── main.py        # generate_users / generate_events / get_ip_for_session / produce_to_kafka
```

## Architecture Concepts To Preserve

These design decisions exist to exercise specific behaviors of the downstream consumer; don't "simplify them away."

- **Three-topic fanout per session.** A single user session triggers events on 1–3 systems within 0–120s of each other. The whole point is correlated cross-topic events keyed by email.
- **Per-system delay profiles** (`DELAY_PROFILE` in spec): system_1 small, system_2 medium, system_3 large. Combined with extra per-partition delay (`partition_number * randint(1,3)` minutes), this is what produces **late arrivals past watermark** on system_3 — a required edge case, not a bug.
- **`ts` vs send time.** The `ts` field in the payload is always the original event time. The Kafka send time = `event_time + delay`. Continuous mode realizes the delay via `time.sleep()`. Don't conflate these.
- **Identity per system.** Each user has three email identities: `user_{id}@1`, `user_{id}@2`, `user_{id}@3`. The message key is the email (UTF-8), so partition assignment is Kafka's default partitioner over the key — do not set partition manually.
- **VPN sharing is intentional.** 20% of the 50 users share IP `10.0.0.1`; the rest get unique IPs `10.1.{i//255}.{i%255}`. This is meant to create false-positive linking signals. Two different users on the same VPN IP is a required negative-case scenario.
- **Random delay floor.** Delays come from `random.gauss(mean, std)` and must be floored at 0 — never produce negative delays.

The full edge-case list (VPN collisions, mid-session IP change, midnight crossing, late arrivals) lives in `simulator_spec.md` — preserve all of them when implementing.

## CLI Modes

```bash
python main.py --date 2026-04-27     # single-day batch run
python main.py --mode continuous     # real-time emission with time.sleep delays
```

## Dependencies & Environment

- `confluent-kafka==2.3.0` (pinned — do not bump without asking).
- `KAFKA_BOOTSTRAP_SERVERS` env var; spec shows both `localhost:9092` and `kafka:9092` (the latter for in-Docker).
- Per-message log line format: `topic | partition | email | event_ts | send_ts`.

## Platform Note

Development host is Windows (bash shell available). Use Unix-style paths in shell commands (`/dev/null`, forward slashes); the `confluent-kafka` wheel install on Windows can be finicky — if `pip install` fails locally, the Docker path is the supported fallback.
