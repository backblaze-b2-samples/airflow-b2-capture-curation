# Commands

## Install

The README installs `b2-capture-curation` globally. Other ways:

- Try it without installing: `uvx --from git+https://github.com/backblaze-b2-samples/airflow-b2-capture-curation b2-capture-curation -h`.
- From a clone, `make install` installs the same command from your checkout; `uv run b2-capture-curation`
  runs it without installing.

The command needs FFmpeg (`ffmpeg` and `ffprobe`) on your `PATH`. It writes local state
(Airflow databases, upload records, the example recording and the demo's captures) to
`.local/capture-curation/` in the current folder.

## Reference

Every command that touches B2 takes `--prefix`, the root prefix that holds `raw/`,
`raw/quarantine/`, `staging/`, `datasets/` and `airflow/logs/`. Errors exit with 2
(configuration or usage), 3 (B2, or the example download), 4 (Airflow) or 5 (FFmpeg missing).

| Command | What it does |
|---|---|
| `b2-capture-curation examples [dir]` | Downloads the example recording (87 MB, a pinned revision of one TII-RATM drone racing flight, CC BY 4.0) once into `.local/capture-curation/downloads/`, checks its SHA-256, and writes eight 11.7 s captures cut from it: `ep-0001` to `ep-0006` to `<dir>/captures/site-a/2026-01-15/` (`ep-0005` with a log failing its CRC check, `ep-0006` with a truncated MP4) and `ep-0007`, `ep-0008` to `<dir>/captures-next/site-a/2026-01-16/`. `dir` defaults to `examples`. Does nothing when they are already there |
| `b2-capture-curation generate <dir>` | For load tests: writes synthetic captures (FFmpeg test patterns, JSON logs with the default topics' names) to `<dir>/<site>/<date>/`: `--episodes` good ones plus `--corrupt` (garbled MCAP) and `--incomplete` (truncated MP4); `--seconds`, `--site`, `--date`, `--seed`, `--start` |
| `b2-capture-curation upload <dir> --prefix P` | Uploads `<dir>/<site>/<date>/*.mcap|*.mp4` to `P raw/<site>/<date>/` and records each key for `cleanup` |
| `b2-capture-curation demo [--prefix BASE]` | Writes the example captures to `.local/capture-curation/examples/` (the first run downloads 87 MB), uploads the six of `captures/` under `BASE demo-<UTC timestamp>/`, runs one scheduled cycle in Airflow standalone and prints the verified release |
| `b2-capture-curation run --prefix P` | Starts Airflow standalone, triggers one DAG run through the Airflow CLI, waits for it, stops Airflow and prints the latest release; `--conf '<json>'` sets [DAG params](#dag-params) for the run and `--topics a,b,c` sets `topics`; `--scheduled` waits for the first scheduled run of this prefix instead (it takes neither option). A failed run names the failed task and the `logs --task` command to read why |
| `b2-capture-curation airflow --prefix P <airflow args>` | Runs any `airflow` command with this sample's configuration: `standalone` for the UI on port 8080, `dags trigger capture_curation`, `dags list-runs capture_curation`; `--schedule` sets the cron (default `@hourly`, `none` for manual runs only) |
| `b2-capture-curation summary --prefix P` | Prints the latest release from its manifest; `--verify` downloads every file and checks size and SHA-256; `--json`; `--dataset` |
| `b2-capture-curation logs --prefix P` | Lists the task logs in `P airflow/logs/`; `--task <id>` prints the newest log of that task, with the exception type, message and raising line of a failed task |
| `b2-capture-curation cleanup --prefix P` | Deletes every version of the raw captures `upload` or `demo` wrote from this folder, everything under `P raw/quarantine/`, `staging/`, `datasets/` and `airflow/logs/`, and the local Airflow state of `P`. Refuses a prefix with no local upload record |

## Make targets

| Target | What it does |
|---|---|
| `make setup` | Installs the locked dependencies into `.venv` |
| `make install` | `uv tool install --editable .` |
| `make unit` | Offline tests (no credentials) |
| `make test` | Offline tests, then the end-to-end test against real B2 when credentials are set |
| `make demo PREFIX=...` | `demo`, optional base prefix |
| `make ui PREFIX=...` | Airflow standalone with the UI, for that prefix |
| `make cleanup PREFIX=...` | `cleanup` |
| `make examples` | `examples`: writes the example captures to `examples/` (not committed) |

## DAG params

Scheduled runs use these defaults; a run triggered with `run --conf` or `run --topics`, from
the UI ("Trigger DAG w/ config"), or with `airflow dags trigger capture_curation --conf '<json>'`
can change them. This triggers one run that keeps three topics at 5 Hz:

```bash
b2-capture-curation run --prefix "$B2_SAMPLE_ROOT" --topics /camera,/imu.plot,/pose-vio --conf '{"sample_hz": 5}'
```

`--conf` must be a JSON object; `--topics` merges into it, and giving `topics` in both is an
error. Both exit with 2 before Airflow starts when invalid, or with `--scheduled`.

| Param | Default | Meaning |
|---|---|---|
| `dataset` | `robot-captures` | Release name: `datasets/<dataset>/v<n>/` |
| `video_fps`, `video_width` | 10, 320 | Frame rate and width of the curated clip (H.264 with libx264, else MPEG-4 Part 2) |
| `sample_hz` | 10 | Most messages per second kept per topic in the curated log |
| `topics` | `/camera`, `/imu.plot`, `/pose-vio` | Topics kept; a capture without one of them is left out |
| `min_duration_s` | 2 | Shorter captures are left out |
| `pair_timeout_minutes` | 60 | How long a capture missing its `.mcap` or `.mp4` waits before quarantine |
| `keep_staging` | false | Keep `staging/<run-id>/` after the release instead of deleting it |

## Your own recordings

Lay the files out as `<dir>/<site>/<date>/<episode>.mcap` and `<episode>.mp4`, date as
`YYYY-MM-DD`, the two files of a capture with the same name. If the camera stream is only
inside the MCAP, extract it to MP4 first (for an H.264 stream, FFmpeg can copy it without
re-encoding).

```text
my-recordings/
  site-lab/2026-12-16/flight-09.mcap
  site-lab/2026-12-16/flight-09.mp4
```

The default `topics` (`/camera`, `/imu.plot`, `/pose-vio`) are channels of the example
recording; `generate` uses the same names. Your recording may name its channels differently, and a capture missing any listed topic is
left out of the release, not quarantined: the reason appears only in the `validate` task log
(`left out (missing topics: ...)`), and the run still succeeds with no new release. List the
channels of a file with the [MCAP CLI](https://mcap.dev/guides/cli) (`mcap info <file>.mcap`
prints each channel's topic, message count and encoding), then pass the ones to keep:

```bash
b2-capture-curation upload my-recordings --prefix "$B2_SAMPLE_ROOT"
b2-capture-curation run --prefix "$B2_SAMPLE_ROOT" --topics /camera,/imu.plot,/pose-vio
b2-capture-curation logs --task validate --prefix "$B2_SAMPLE_ROOT"
```

`sample_hz` keeps at most that many messages per second of every listed topic. For a
compressed-video topic (for example `foxglove.CompressedVideo` with H.264), dropping messages
drops frames the remaining ones depend on, so that topic in the curated `log.mcap` no longer
decodes as video: use `camera.mp4` as the curated video, and leave the video topic out of
`topics` unless you only need its timestamps.

## Docker Compose

`compose.yaml` runs the same Airflow standalone in a container (Debian, Python 3.12, FFmpeg,
the locked dependencies) and serves the UI on `http://localhost:8080`. It reads `B2_*` from
`.env`, mounts `examples/` read-only, and keeps its state (Airflow database, upload records) in
a named volume. The root prefix comes from `B2_SAMPLE_ROOT` in your shell: keep it exported in
the shell where you run every `docker compose` command below, `down` included, since Compose
reads it for each of them.

Write the example captures on your machine first, since the container sees `examples/`
read-only. This needs the command installed ([Install](#install)) and FFmpeg, and downloads
87 MB once:

```bash
b2-capture-curation examples
```

This builds the image and starts Airflow in the background:

```bash
export B2_SAMPLE_ROOT=airflow-b2-capture-curation/my-first-run/
docker compose up --build -d
```

Airflow prints the generated password for the UI user `admin` when it first starts; this shows
it again:

```bash
docker compose logs airflow | grep "Password for user"
```

This uploads the example captures to `raw/` under your prefix, from inside the
container:

```bash
docker compose exec airflow b2-capture-curation upload examples/captures --prefix "$B2_SAMPLE_ROOT"
```

The DAG starts paused. Unpausing it, here or in the UI, starts a scheduled run at once; after
that it runs hourly. The command prints the previous `is_paused` value (`True`); `dags list` in
place of `dags unpause capture_curation` shows `False` afterwards:

```bash
docker compose exec airflow b2-capture-curation airflow --prefix "$B2_SAMPLE_ROOT" dags unpause capture_curation
```

To start another run from the command line instead of the UI, once the DAG is unpaused:

```bash
docker compose exec airflow b2-capture-curation airflow --prefix "$B2_SAMPLE_ROOT" dags trigger capture_curation
```

`dags list-runs capture_curation` in place of `dags trigger` shows each run's state, as does
the UI. When the run has finished, this checks the release and lists the task logs in B2:

```bash
docker compose exec airflow b2-capture-curation summary --verify --prefix "$B2_SAMPLE_ROOT"
docker compose exec airflow b2-capture-curation logs --prefix "$B2_SAMPLE_ROOT"
```

Cleanup runs inside the container too, because the record of uploaded keys is in its volume.
Then `down -v` stops Airflow and deletes the volume:

```bash
docker compose exec airflow b2-capture-curation cleanup --prefix "$B2_SAMPLE_ROOT"
docker compose down -v
```
