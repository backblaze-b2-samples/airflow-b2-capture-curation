# Walkthrough

This runs the whole workflow from a clone, with eight real captures that
`b2-capture-curation examples` writes to `examples/`: a first scheduled cycle that quarantines
two bad captures and publishes release v1, a check of the release and its task logs in B2, a
second cycle triggered from the Airflow CLI that publishes v2, a cycle with nothing new, the
Airflow UI, and cleanup.

The captures come from one flight of the TII-RATM drone racing dataset, as converted to MCAP
by Voxel51 (CC BY 4.0, see [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md#data)). The
command downloads that 87 MB recording at a pinned revision, checks its SHA-256, and cuts the
93.3 seconds in which its camera records into eight consecutive episodes of 11.7 seconds. Each
episode is an MCAP log with every channel's messages in its time window (camera, IMU, pose,
point clouds, transforms) and a 640x480 MP4 of the same window, re-encoded from the log's H.264
camera stream. `examples/captures/site-a/2026-01-15/` holds `ep-0001` to `ep-0006`, where
`ep-0005` has a log whose first chunk fails its CRC check and `ep-0006` an MP4 cut in half.
`examples/captures-next/site-a/2026-01-16/` holds two more good captures, `ep-0007` and
`ep-0008`. The files are not committed; the command writes them, and does nothing when they are
already in place. `examples/fetch.sh` runs the same command for this folder.

## 1. Set up

This installs the locked dependencies (Airflow 3.4.1 and its Amazon provider, boto3, the MCAP
library) into `.venv`, installs the `b2-capture-curation` command from this checkout so the
steps below call it by name, writes the example captures, and copies the settings template. Run the steps from the clone's
folder: they read `examples/` and `.env` from there. Create the bucket and key first, fill in
`.env`, and keep `B2_SAMPLE_ROOT` exported: [setup-b2.md](setup-b2.md).

```bash
git clone https://github.com/backblaze-b2-samples/airflow-b2-capture-curation
cd airflow-b2-capture-curation
make setup
make install
b2-capture-curation examples
cp .env.example .env
```

**Expected:**

**In the terminal:**

- `make setup` and `make install` end without an error.
- `b2-capture-curation --version` prints the version.
- `ffprobe -version` prints a version (FFmpeg is installed).
- `b2-capture-curation examples` shows the download growing to 86.9 MB, then each of the 8
  episodes, and lists 16 files, 100.5 MB in all. It took 15 seconds on an Apple M4 Max with a
  fast connection; a second run prints `Already up to date`.

**On disk:**

- `.venv/` exists, and `.env` holds your bucket, region and key.
- `examples/captures/site-a/2026-01-15/` holds `ep-0001.mcap`, `ep-0001.mp4` through
  `ep-0006.mcap`, `ep-0006.mp4`: each `.mcap` about 11 MB, each `.mp4` about 1.7 MB, except
  `ep-0006.mp4` at about 0.8 MB. `examples/captures-next/site-a/2026-01-16/` holds `ep-0007`
  and `ep-0008`.
- The recording is cached in `.local/capture-curation/downloads/`.

If a command fails, see [If it does not work](setup-b2.md#if-it-does-not-work).

## 2. Upload the first captures

This uploads the twelve files of `examples/captures/` to `raw/site-a/2026-01-15/` under your
root prefix, and records each key in `.local/capture-curation/` so that cleanup can remove
them later.

```bash
b2-capture-curation upload examples/captures --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

- The terminal announces 12 files, 75.6 MB, and counts 12 of 12.
- In B2, `<prefix>raw/site-a/2026-01-15/` holds `ep-0001.mcap`, `ep-0001.mp4` through
  `ep-0006.mcap`, `ep-0006.mp4`.

## 3. Run the first scheduled cycle

This starts Airflow standalone for your prefix (API server and UI, scheduler, DAG processor),
unpauses the `capture_curation` DAG, waits for the scheduled run that starts at once, then
pauses the DAG and stops Airflow. It took 90 seconds on an Apple M4 Max: 26 for Airflow to
start and 57 for the run. The
run discovers the six captures, quarantines `ep-0005` and `ep-0006`, re-encodes the other four
with FFmpeg, downsamples their logs with the MCAP library, and publishes release v1.

```bash
b2-capture-curation run --scheduled --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

**In the terminal:**

- A run whose id starts with `scheduled__` reaches `success`.
- The summary shows release v1 with 4 episodes, 8 files, and 2 quarantined captures:
  `ep-0005` as `corrupt: MCAP log is not readable: CRCValidationError` and `ep-0006` as
  `incomplete: MP4 has no 'moov' index (truncated)`.

**In B2:**

- `<prefix>raw/quarantine/site-a/2026-01-15/ep-0005/` and `ep-0006/` each hold a copy of the
  capture's two files and a `quarantine.json` with the reason.
- `<prefix>raw/site-a/2026-01-15/` still holds all twelve original files.
- `<prefix>datasets/robot-captures/v1/` holds `episodes/site-a/2026-01-15/ep-0001/` to
  `ep-0004/`, each with `camera.mp4` and `log.mcap`, and `manifest.json`.
- `<prefix>staging/` is empty: the run removes its staging files after the release.

## 4. Check the release

This downloads every file the v1 manifest lists and compares its size and SHA-256 with the
manifest.

```bash
b2-capture-curation summary --verify --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

- The last line reports 8 of 8 files matching the manifest.
- Opening `manifest.json` from B2 shows `"version": 1`, `"parent": null`, four `episodes` with
  their `files` and `source` keys and hashes, and the two captures under `quarantined`.
- A curated `camera.mp4` (about 0.2 MB) plays as a 320x240 clip of 11.7 seconds; `ffprobe`
  reports 10 fps. A curated `log.mcap` (about 1.2 MB) keeps about 330 of the episode's 30,000
  or so messages: `/camera`, `/imu.plot` and `/pose-vio` at 10 Hz. Each episode's `stats` in
  the manifest records both counts.

## 5. Read the task logs from B2

Airflow remote logging wrote each task's log to `airflow/logs/` under your prefix, through
the same connection as the DAG. The first command lists them; the second prints the newest
`discover` log.

```bash
b2-capture-curation logs --prefix "$B2_SAMPLE_ROOT"
b2-capture-curation logs --task discover --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

- The list has one log for `discover`, `validate` and `publish`, and one per capture for
  `transform` (`map_index=0` to `3`), under `dag_id=capture_curation/run_id=scheduled__...`.
- The `discover` log reports 6 new captures ready and latest release v0.
- When a task fails, `logs --task <task>` also prints the exception type and message and the
  line that raised it, and a failed `run` names the task to pass.

## 6. Add captures and trigger the second cycle

This uploads the two captures of `examples/captures-next/` (4 files, 24.9 MB), then starts
Airflow again and
triggers one run through the Airflow CLI (`airflow dags trigger`). The run finds only the new
captures, since v1's manifest lists the first four and the quarantine records cover the other
two.

```bash
b2-capture-curation upload examples/captures-next --prefix "$B2_SAMPLE_ROOT"
b2-capture-curation run --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

- A run whose id starts with `manual__` reaches `success`; the command took 64 seconds.
- The summary shows release v2 (parent v1) with 6 episodes, 2 new in this release, and no
  quarantined capture.
- In B2, `<prefix>datasets/robot-captures/v2/` holds only `ep-0007` and `ep-0008` and its
  `manifest.json`; the manifest lists those two with `"release": "v2"` and the first four with
  `"release": "v1"` and their `v1/` keys.

To change [DAG params](commands.md#dag-params) for a triggered run, `run` takes `--conf`
with a JSON object and `--topics` with comma-separated MCAP channel names, for example
`b2-capture-curation run --prefix "$B2_SAMPLE_ROOT" --conf '{"video_width": 640}'`.

## 7. Run once more with nothing new

```bash
b2-capture-curation run --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

- The run reaches `success` (the command took 41 seconds), and the summary still shows
  release v2.
- No `<prefix>datasets/robot-captures/v3/` appears.

## 8. Trigger from the Airflow UI (optional)

This starts Airflow standalone in the foreground with the UI. Sign in as `admin` with the
password from the file the first line names and open the `capture_curation` DAG. The
earlier steps leave it paused, and a run triggered on a paused DAG stays queued, so unpause it
first with the toggle next to its name, then click Trigger. Unpausing also starts a scheduled
run at once when none has run in the current hour; step 3's run usually already covers it.
Stop Airflow with Ctrl+C; the next `run` pauses the DAG again.

```bash
b2-capture-curation airflow --prefix "$B2_SAMPLE_ROOT" standalone
```

**Expected:**

- The UI at the printed `http://localhost:<port>` lists `capture_curation` with tasks
  `discover`, `validate`, `transform` and `publish`.
- The triggered run, and a scheduled run if unpausing started one, succeeds and publishes
  nothing new; its task logs open in the UI, read from B2.

## 9. Clean up

This deletes every version of the sixteen files steps 2 and 6 uploaded, everything the DAG
wrote under your prefix (quarantine, staging, releases, task logs), and the local Airflow state
for the prefix. It refuses a prefix that this folder never uploaded to.

```bash
b2-capture-curation cleanup --prefix "$B2_SAMPLE_ROOT"
```

**Expected:**

- The terminal reports the number of object versions deleted: 75 after steps 2 to 7 (step 8
  adds its run's task logs).
- In B2, nothing is left under `<prefix>`.
- `.local/capture-curation/airflow/` no longer has a folder for the prefix, so step 3 works
  again from the start.
