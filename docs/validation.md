# Validation at volume

A local run of the DAG over a realistic capture volume: four scheduled cycles in Airflow
standalone on one machine against a B2 bucket, with corrupt and incomplete captures injected,
one run killed during publish, and every release, quarantine copy and raw object checked
afterwards. All figures below were measured in that run.

## Setup

| Item | Value |
|---|---|
| Machine | Apple M4 Max, 14 CPU cores, 36 GB RAM, macOS 26.7.3, CPU only |
| Software | Python 3.12, Apache Airflow 3.4.1 (standalone, SQLite, LocalExecutor), Amazon provider 9.42.0, FFmpeg 8.1.1 |
| B2 | A bucket in region `us-east-005`; every key under one root prefix |
| Schedule | `*/5 * * * *`; Airflow stayed up between cycles, except for the kill in cycle 3 |
| DAG params | Defaults (`video_fps` 10, `video_width` 320, `sample_hz` 10, three topics, `min_duration_s` 2) |

## Volume

The run models three days of capture from a small fleet: each day, two robots (sites) record
50 one-minute episodes each, and each robot also uploads 2 corrupt and 2 incomplete captures.
A first batch of 8 one-minute captures from a fourth site went in with day one.

| | Value |
|---|---|
| Captures | 332 (MCAP log + MP4 clip each, 60 s, 640x360 at 30 fps): 308 good, 12 corrupt, 12 incomplete |
| Raw objects | 664, 3,492,248,802 bytes |
| Sites and dates | Four sites (`robot-01` to `robot-03` and the first batch's site), four dates |

Each day's batch (about 1.13 GB) was uploaded once the previous cycle's `discover` task had
finished, so each cycle found one new day. These uploads used 8 parallel PUTs through the
sample's own client, outside the DAG; the sample's `upload` command sends one file at a time.

## Cycles

| Cycle | Captures discovered | Released | Quarantined (corrupt, incomplete) | Filtered | Raw bytes processed | Release files (bytes) | Release | Run time |
|---|---|---|---|---|---|---|---|---|
| 1 | 116 | 108 | 8 (4, 4) | 0 | 1,232,367,338 | 216 (54,072,490) | v1 | 10 min 5 s |
| 2 | 108 | 100 | 8 (4, 4) | 0 | 1,129,924,764 | 200 (49,070,687) | v2 | 9 min 22 s |
| 3 (killed during publish) | 108 | 100 | 8 (4, 4) | 0 | 1,129,956,700 | 200 (49,075,396) | v4 | 15 min 15 s |
| 4 | 0 | 0 | 0 | 0 | 0 | none | stays v4 | 15 s |

Run time is the DAG run's start to end in Airflow. Cycle 3 includes the kill, the restart, and
the wait for Airflow to notice the killed task: the scheduler re-schedules a task whose
heartbeat stops after `[scheduler] task_instance_heartbeat_timeout`, 300 seconds by default in
Airflow 3.4.1. The retried publish wrote the v4 manifest 9 min 7 s after the kill.

## Interrupted publish

In cycle 3, every Airflow process was killed with SIGKILL once 20 objects of the new release
had been copied, and Airflow standalone was started again:

- `datasets/robot-captures/v3/` was left with 21 objects and no `manifest.json`; the latest
  release stayed v2.
- After the restart, Airflow retried the `publish` task (attempt 2), which released the same
  100 captures as v4 with parent v2 and removed the run's staging files.
- No capture appears in more than one release: v1, v2 and v4 hold 108, 100 and 100 distinct
  new captures, and the v4 manifest lists all 308 once.
- The 21 objects under `v3/` are not listed by any manifest.

## Checks after all cycles

- Raw captures: all 664 raw objects were downloaded after the last cycle; each SHA-256
  equals that of the local file that was uploaded.
- Quarantine: 24 records, 12 `corrupt` and 12 `incomplete`, exactly the injected captures, each
  with its reason. The 48 copies under `raw/quarantine/` are byte-identical (SHA-256) to their
  raw originals, which stay in place.
- Coverage: every one of the 332 captures is either in release v4 (308) or quarantined (24).
- Releases: in v1, v2 and v4, `manifest.json` is the most recent object of its folder.
  `b2-capture-curation summary --verify` downloaded the 616 files the v4 manifest lists
  (152,218,573 bytes) and all match its sizes and SHA-256.
- Task logs: 320 log objects under `airflow/logs/`, one per task attempt that finished
  (discover, validate, publish and one transform per released capture in cycles 1 to 3;
  discover, validate and publish in cycle 4). The publish attempt that was killed left no
  log in B2; its retry did.
- No staging objects were left.

## Reproduce it

`generate` writes synthetic captures for load tests, with the channel names of the default
`topics`. Generate one day for one site, then upload it under your root prefix:

```bash
b2-capture-curation generate captures/day1 --episodes 50 --corrupt 2 --incomplete 2 --seconds 60 --site robot-01 --date 2026-11-02
b2-capture-curation upload captures/day1 --prefix "$B2_SAMPLE_ROOT"
```

This runs Airflow with a 5-minute schedule. `standalone` keeps running in this terminal until
Ctrl+C:

```bash
b2-capture-curation airflow --prefix "$B2_SAMPLE_ROOT" --schedule "*/5 * * * *" standalone
```

The DAG starts paused. From a second terminal in the same folder, with `B2_SAMPLE_ROOT`
exported, this unpauses it, and the first scheduled run starts at once. Airflow prints the
previous `is_paused` value (`True`); `dags list` in place of `dags unpause capture_curation`
shows `False` afterwards:

```bash
b2-capture-curation airflow --prefix "$B2_SAMPLE_ROOT" dags unpause capture_curation
```

Upload the next day while a cycle runs, and check each release from the second terminal:

```bash
b2-capture-curation summary --verify --prefix "$B2_SAMPLE_ROOT"
```
