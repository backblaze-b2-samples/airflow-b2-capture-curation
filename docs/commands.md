# Commands

## Install

The README installs `b2-capture-curation` globally. Other ways:

- Try it without installing: `uvx --from git+https://github.com/backblaze-b2-samples/airflow-b2-capture-curation b2-capture-curation -h`.
- From a clone, `make install` installs the same command from your checkout; `uv run b2-capture-curation`
  runs it without installing.

The command needs FFmpeg (`ffmpeg` and `ffprobe`) on your `PATH`. It writes local state
(Airflow databases, upload records, generated captures) to `.local/capture-curation/` in the
current folder.

## Reference

Every command that touches B2 takes `--prefix`, the root prefix that holds `raw/`,
`raw/quarantine/`, `staging/`, `datasets/` and `airflow/logs/`. Errors exit with 2
(configuration or usage), 3 (B2), 4 (Airflow) or 5 (FFmpeg missing).

| Command | What it does |
|---|---|
| `b2-capture-curation generate <dir>` | Writes synthetic captures to `<dir>/<site>/<date>/`: `--episodes` good ones plus `--corrupt` (garbled MCAP) and `--incomplete` (truncated MP4); `--seconds`, `--site`, `--date`, `--seed`, `--start` |
| `b2-capture-curation upload <dir> --prefix P` | Uploads `<dir>/<site>/<date>/*.mcap|*.mp4` to `P raw/<site>/<date>/` and records each key for `cleanup` |
| `b2-capture-curation demo [--prefix BASE]` | Generates six captures, uploads them under `BASE demo-<UTC timestamp>/`, runs one scheduled cycle in Airflow standalone and prints the verified release |
| `b2-capture-curation run --prefix P` | Starts Airflow standalone, triggers one DAG run through the Airflow CLI, waits for it, stops Airflow and prints the latest release; `--scheduled` waits for the first scheduled run of this prefix instead |
| `b2-capture-curation airflow --prefix P <airflow args>` | Runs any `airflow` command with this sample's configuration: `standalone` for the UI on port 8080, `dags trigger capture_curation`, `dags list-runs capture_curation`; `--schedule` sets the cron (default `@hourly`, `none` for manual runs only) |
| `b2-capture-curation summary --prefix P` | Prints the latest release from its manifest; `--verify` downloads every file and checks size and SHA-256; `--json`; `--dataset` |
| `b2-capture-curation logs --prefix P` | Lists the task logs in `P airflow/logs/`; `--task <id>` prints the newest log of that task |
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
| `make examples` | Regenerates the committed captures in `examples/` |

## DAG params

Scheduled runs use these defaults; a run triggered from the UI ("Trigger DAG w/ config") or
with `airflow dags trigger capture_curation --conf '<json>'` can change them.

| Param | Default | Meaning |
|---|---|---|
| `dataset` | `robot-captures` | Release name: `datasets/<dataset>/v<n>/` |
| `video_fps`, `video_width` | 10, 320 | Frame rate and width of the curated clip (H.264 with libx264, else MPEG-4 Part 2) |
| `sample_hz` | 10 | Most messages per second kept per topic in the curated log |
| `topics` | `/imu`, `/odom`, `/camera/frame` | Topics kept; a capture without one of them is left out |
| `min_duration_s` | 2 | Shorter captures are left out |
| `pair_timeout_minutes` | 60 | How long a capture missing its `.mcap` or `.mp4` waits before quarantine |
| `keep_staging` | false | Keep `staging/<run-id>/` after the release instead of deleting it |

## Docker Compose

`compose.yaml` runs the same Airflow standalone in a container (Debian, Python 3.12, FFmpeg,
the locked dependencies) and serves the UI on `http://localhost:8080`. It reads `B2_*` from
`.env`, mounts `examples/` read-only, and keeps its state (Airflow database, upload records) in
a named volume. The root prefix comes from `B2_SAMPLE_ROOT` in your shell: keep it exported in
the shell where you run every `docker compose` command below, `down` included, since Compose
reads it for each of them.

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

This uploads the committed example captures to `raw/` under your prefix, from inside the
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
