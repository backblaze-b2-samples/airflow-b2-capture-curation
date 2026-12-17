# AGENTS.md

Canonical instructions for AI coding agents and people working on
`airflow-b2-capture-curation`. `CLAUDE.md` only points here.

## What this is

A worker: an Apache Airflow 3 DAG (`capture_curation`) that curates raw robot captures (MCAP
log + MP4 clip pairs) in Backblaze B2 into versioned dataset releases, plus a CLI,
`b2-capture-curation`, that writes the example captures (real episodes cut from a pinned public
drone flight), uploads captures, runs Airflow standalone and inspects releases, logs and
cleanup. Synthetic captures (`generate`) are only for load tests.

- Entrypoints: `capture_curation/dags/capture_curation.py` (the DAG: TaskFlow tasks
  `discover` -> `validate` -> `transform` (mapped per capture) -> `publish`, no custom
  operators); `capture_curation/cli.py` (`main`); `compose.yaml` + `Dockerfile`.
- Modules: `curation.py` (the work behind each task, over a `Store`), `store.py` (`Store` on
  boto3, `HookStore` on `S3Hook`), `captures.py` (synthetic generator, MCAP and MP4
  validation), `examples.py` (download of the pinned recording with its SHA-256, split into
  the eight example episodes),
  `transform.py` (FFmpeg transcode, MCAP downsampling, filters, `Options`), `config.py`
  (settings, endpoint, boto3 client, Airflow connection and environment), `runner.py`
  (Airflow standalone start, trigger, wait, stop), `ledger.py` (uploaded keys for cleanup).
- Extension points: a new check in `captures.check_mcap` / `check_mp4`; a new filter in
  `transform.select`; a new curated output in `curation.transform` (add its file to `files`);
  a new DAG param in the DAG's `params` and `transform.Options.from_params`; manifest fields in
  `curation.publish`.

## Commands

| Purpose | Command | Needs B2 credentials |
|---|---|---|
| Setup | `make setup` | No |
| Example captures (downloads 87 MB once, gitignored) | `make examples` | No |
| Offline tests | `make unit` | No |
| Offline and real-B2 end-to-end tests | `make test` (optional `TEST_PREFIX`, `TEST_PREFIX_LARGE`, `KEEP_TEST_OBJECTS=1`) | Yes, for the end-to-end tests |
| Demo against real B2 | `make demo PREFIX="$B2_SAMPLE_ROOT"` | Yes |
| Airflow UI for a prefix | `make ui PREFIX="$B2_SAMPLE_ROOT"` | Yes |
| Cleanup | `make cleanup PREFIX=<root printed by demo>` | Yes |

## B2 integration

- boto3 over the S3-compatible API, endpoint `https://s3.<B2_REGION>.backblazeb2.com`
  (`config.endpoint_for`). Every storage client sets the user agent
  `b2ai-airflow-capture-curation`:
  - the CLI's client: `config.s3_client` (`Config(**BOTO_CONFIG)`);
  - the DAG's `S3Hook` and Airflow's S3 remote task log handler: the Airflow connection
    `b2_default` from `config.airflow_connection`, whose extras carry `endpoint_url` and
    `config_kwargs` (the same `BOTO_CONFIG`). `config.airflow_env` passes it as
    `AIRFLOW_CONN_B2_DEFAULT` and sets `[logging] remote_base_log_folder` to
    `s3://<bucket>/<prefix>airflow/logs`.
  - `tests/test_config_and_user_agent.py` captures the User-Agent header of a request from
    each of the three clients and fails if the value is missing.
- Operations: list_objects_v2, get_object, put_object, copy_object, head_object,
  delete_object (staging after a release, and cleanup with exact version ids from
  list_object_versions). No bucket, lifecycle, CORS or key changes.
- Configuration comes only from the environment or `.env`, under `B2_APPLICATION_KEY_ID`,
  `B2_APPLICATION_KEY`, `B2_BUCKET_NAME`, `B2_REGION` and `B2_PUBLIC_URL_BASE` (unused), with no
  aliases. The DAG also reads `CAPTURE_CURATION_PREFIX` and `CAPTURE_CURATION_SCHEDULE`, which
  `config.airflow_env` sets.
- Every key goes under a root prefix given at run time (`--prefix`): `raw/`, `raw/quarantine/`,
  `staging/<run-id>/`, `datasets/<name>/v<n>/`, `airflow/logs/`. `demo` writes under
  `<base>demo-<UTC timestamp>/`, base `airflow-b2-capture-curation/` by default; the
  end-to-end test under `TEST_PREFIX` or `airflow-b2-capture-curation/test-<UTC timestamp>/`,
  and the large-file one (files over 8 MB, multipart raw uploads) under `TEST_PREFIX_LARGE` or
  `airflow-b2-capture-curation/test-large-<UTC timestamp>/`. All clean up only what they wrote.

## Conventions

- Raw captures are never changed or removed by the DAG: quarantine copies them, checks each
  copy, then writes its record. The manifest is written after every release file is copied and
  checked (size, and an ETag equal to the MD5 `transform` computed); a `v<n>/` without
  `manifest.json` is not a release, and the next run takes the next number. Keep both
  properties; `tests/test_curation.py` and `tests/test_large_files.py` check them.
- Copies are never checked against their source's ETag: a multipart upload (boto3
  `upload_file` and `S3Hook.load_file` above 8 MB, or a robot's own uploader) has an ETag
  `<hex>-<parts>` that is not an MD5, while a CopyObject result's ETag is the MD5 of the
  content. Staging uploads are one PutObject through the hook's client (up to 5 GB), never
  `load_file`. The test `FakeStore` emulates multipart ETags.
- Credentials, bucket names, account and bucket ids, tokens and signed URLs never reach output,
  logs or commits. The Airflow environment holds the key only in `AIRFLOW_CONN_B2_DEFAULT`;
  never print it. `.env` and `.local/` stay gitignored.
- Keep the user informed: a command that does work prints at once (`--help`, `--version`,
  usage and validation errors print only their own text); announce each step that may take
  over 10 seconds (what it does, size or duration if known); show n of N, bytes or percent
  when the total is known; progress goes to stderr and animates only on a terminal.
- Missing prerequisites, invalid configuration and external failures give short, actionable,
  secret-safe errors with distinct exit codes (2 configuration, 3 B2 or the examples download,
  4 Airflow, 5 FFmpeg). An error or interrupted run leaves the sample usable.
- Keys read from the bucket are parsed against the layout (`curation.parse_raw`) before they
  become local paths or new keys; unrecognized keys are ignored.
- `examples/` holds only its `.gitignore` and `fetch.sh` (which runs `b2-capture-curation
  examples`): the example captures are fetched, never committed.
  Their source is pinned by revision, size and SHA-256 in `examples.SOURCE`; the default DAG
  `topics` are channels of that recording, and `generate` uses the same names.
- Library safety defaults for untrusted input stay on: MCAP is read with CRC validation, and
  FFmpeg only decodes and encodes local files.
