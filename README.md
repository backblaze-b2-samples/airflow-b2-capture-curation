# airflow-b2-capture-curation

An Apache Airflow DAG that curates raw robot captures, MCAP logs and MP4 camera clips, into
versioned training-dataset releases on a schedule. Each run discovers new captures under
`raw/<site>/<date>/`, copies corrupt or incomplete ones to `raw/quarantine/`, transforms the
rest with FFmpeg and the MCAP library into `staging/<run-id>/`, and publishes
`datasets/<name>/v<n>/` with its `manifest.json` written last. Raw captures are never changed
or removed. It stores captures, releases and Airflow task logs in [Backblaze B2 Cloud Storage](https://www.backblaze.com/sign-up/ai-cloud-storage?utm_source=github&utm_medium=referral&utm_campaign=ai_artifacts&utm_content=b2ai-airflow-capture-curation) through boto3 and the Airflow Amazon provider's `S3Hook`.

## Example output

`b2-capture-curation demo` uploads six captures cut from a real drone flight
([TII-RATM](THIRD_PARTY_NOTICES.md#data), CC BY 4.0): four good, one with a log failing its CRC
check, one with a truncated MP4. After one scheduled Airflow cycle it prints the release:

```text
Release v1 of robot-captures (parent none), written <time> by run scheduled__<time>
  manifest:   <prefix>datasets/robot-captures/v1/manifest.json
  episodes:   4 (4 new in this release), 8 files
  quarantined in this run: 2, left out by filters: 0
    site-a/2026-01-15/ep-0005 -> raw/quarantine/site-a/2026-01-15/ep-0005/ (corrupt: MCAP log is not readable: CRCValidationError)
    site-a/2026-01-15/ep-0006 -> raw/quarantine/site-a/2026-01-15/ep-0006/ (incomplete: MP4 has no 'moov' index (truncated))
  verified:   8 of 8 files match the manifest's size and SHA-256
```

In B2, under the demo's root prefix:

- `raw/site-a/2026-01-15/ep-000N.mcap|.mp4`: the six 11.7 s captures, byte for byte as uploaded.
- `raw/quarantine/site-a/2026-01-15/ep-0005/` and `ep-0006/`: copies of the bad captures and a
  `quarantine.json` with the reason.
- `datasets/robot-captures/v1/episodes/.../camera.mp4` (320 px wide, 10 fps, no audio) and
  `log.mcap` (`/camera`, `/imu.plot` and `/pose-vio` at 10 Hz), then `manifest.json` with each
  file's size and SHA-256 and each source capture's key and SHA-256.
- `airflow/logs/dag_id=capture_curation/run_id=.../task_id=.../attempt=1.log`: the task logs,
  written by Airflow remote logging.

## Why Backblaze B2

Robot fleets produce large, append-only capture data that many jobs read: curation, training,
audits. B2 holds the raw captures, the quarantine, the immutable releases and the Airflow task
logs in one S3-compatible bucket, so the DAG, its logs and every training job use the same
endpoint and keys, and a release stays readable by any S3 client long after the Airflow
deployment that built it is gone.

## Quick start

You need a Backblaze B2 bucket and the application keys in [docs/setup-b2.md](docs/setup-b2.md),
which shows how to create them. `b2-capture-curation` is a sample, not part of the official B2 CLI. It reads the variables in [.env.example](.env.example) from the
environment or from a `.env` in the current directory. You also need
[uv](https://docs.astral.sh/uv/) and FFmpeg (`ffmpeg` and `ffprobe` on your `PATH`).

The demo downloads the example recording once (87 MB), writes under a new
`demo-<UTC timestamp>/` folder inside your root prefix, starts Airflow standalone here (state
in `.local/capture-curation/`), waits for the scheduled run, checks every SHA-256 of the
release, and stops Airflow. It took 140 seconds on an Apple M4 Max with the recording cached:
27 for Airflow to start and 57 for the run.

```bash
uv tool install git+https://github.com/backblaze-b2-samples/airflow-b2-capture-curation
b2-capture-curation demo --prefix "$B2_SAMPLE_ROOT"
```

It produces the [example output](#example-output). Step by step, with the captures
`b2-capture-curation examples` writes to `examples/`, a second cycle, the task logs and the
Airflow UI: [docs/walkthrough.md](docs/walkthrough.md).
To run Airflow in Docker instead, see [Docker Compose](docs/commands.md#docker-compose).

The demo prints its root prefix and the cleanup command. Cleanup deletes every version of the
raw captures it uploaded and everything the DAG wrote under that root (quarantine, staging,
releases, task logs), plus the local Airflow state for it:

```bash
b2-capture-curation cleanup --prefix "<root printed by the demo>"
```

## When to use it

- You collect robot logs and camera video in object storage and want scheduled, auditable
  dataset releases without writing custom Airflow operators.
- You need corrupt or partial uploads kept aside for inspection instead of silently dropped.
- You want training jobs to read a release only when it is complete: a reader that requires
  `manifest.json` never sees a half-published version.
- You already run Airflow and want its S3 hook and remote task logs pointed at B2.

A streaming system fits better when captures must be processed within seconds of arrival.
Tools such as DVC or LakeFS fit better when you need branching and merging of dataset history.

## Limits

- A capture is a pair `<episode>.mcap` + `<episode>.mp4` under `raw/<site>/<date>/` (date as
  `YYYY-MM-DD`); other keys are counted and ignored. A pair missing one file waits
  `pair_timeout_minutes` (60) before it is quarantined as incomplete.
- Validation is structural: MCAP records with CRC checks and a footer; MP4 through `ffprobe`.
  Content problems such as a frozen camera or sensor dropouts are not detected.
- The curation settings are DAG params set for the example captures: `video_fps` 10,
  `video_width` 320, `sample_hz` 10, `topics` `/camera`, `/imu.plot`, `/pose-vio`,
  `min_duration_s` 2. Set them for your own data with `run --topics` and `run --conf`, in the
  Airflow UI or in the DAG file. Captures without the listed topics or shorter than
  `min_duration_s` are left out, not quarantined: the reason is only in the `validate` task
  log, the next release's manifest lists them under `filtered`, and until then each cycle
  checks them again.
- Downsampling a compressed-video topic inside the MCAP (`sample_hz`) leaves that topic
  undecodable as video; `camera.mp4` is the curated video.
- Each manifest lists every episode released so far; new files go into the new version's
  folder and earlier files are referenced where they are. A version folder without
  `manifest.json` (an interrupted publish) is never a release; the next attempt publishes the
  next number. When Airflow itself is killed, the restarted scheduler retries the interrupted
  task once its heartbeat times out (`[scheduler] task_instance_heartbeat_timeout`, 300 s by
  default).
- Objects are copied with single-request `CopyObject`, so each file must be under 5 GB.
- Airflow standalone with SQLite and the Docker Compose file are for local evaluation, not a
  production Airflow deployment.

## FAQ

**Does it need a GPU or a specific operating system?**
No. It runs on CPU. It was tested on macOS on Apple Silicon (M4 Max) with Python 3.12, Airflow
3.4.1, the Amazon provider 9.42.0 and FFmpeg 8.1.1. The Docker Compose setup uses a Debian image.
A local validation run processed 332 one-minute captures (3.5 GB) in four scheduled cycles,
with injected bad captures and a killed publish: [docs/validation.md](docs/validation.md).
That machine has 36 GB of RAM and used a bucket in `us-east-005`; the cycles took 10 min 5 s,
9 min 22 s, 15 min 15 s (with the kill and restart) and 15 s (nothing new).

**What does it store in B2, and how do I remove it?**
Everything goes under the root prefix you pass: `raw/`, `raw/quarantine/`, `staging/`,
`datasets/` and `airflow/logs/`. `b2-capture-curation cleanup --prefix <root>` deletes what the
demo or `upload` wrote from this folder and everything the DAG wrote under that root.

**How do I run it on my own captures?**
Lay them out as `<site>/<date>/<episode>.mcap` and `.mp4`, upload, and pass your MCAP channel
names: with the default topics, other channel names are left out. See
[Your own recordings](docs/commands.md#your-own-recordings).

```bash
b2-capture-curation upload my-recordings --prefix "$B2_SAMPLE_ROOT"
b2-capture-curation run --prefix "$B2_SAMPLE_ROOT" --topics /camera,/imu --conf '{"sample_hz": 5}'
```

**Why does B2 answer `AccessDenied`?**
The application key is limited to a prefix and the sample used another one. See
[If it does not work](docs/setup-b2.md#if-it-does-not-work).

## Docs and license

- [docs/commands.md](docs/commands.md): every command, Docker Compose, and other ways to install.
- [docs/setup-b2.md](docs/setup-b2.md): the bucket and keys.
- [docs/walkthrough.md](docs/walkthrough.md): the full workflow with the example captures.
- [docs/validation.md](docs/validation.md): a run at volume, with the numbers per cycle.
- [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md): Airflow, boto3, MCAP and FFmpeg licenses, and the example data's attribution.

MIT, see [LICENSE](LICENSE).
