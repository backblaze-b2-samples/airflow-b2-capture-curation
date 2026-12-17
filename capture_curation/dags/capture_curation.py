"""capture_curation: curate raw robot captures in B2 into versioned dataset releases.

discover -> validate (quarantine bad captures) -> transform (one mapped task per capture)
-> publish (copy into datasets/<name>/v<n>/, manifest.json written last).

Plain TaskFlow tasks and Airflow's S3Hook, no custom operators. The hook's client and the
remote task log handler both use the `b2_default` connection, whose extras set the B2
endpoint and the user agent. Settings come from the environment that `b2-capture-curation
airflow ...` (or the Docker image) sets: CAPTURE_CURATION_PREFIX, B2_BUCKET_NAME and,
optionally, CAPTURE_CURATION_SCHEDULE.
"""
from __future__ import annotations

import logging
import os

from airflow.sdk import CronTriggerTimetable, Param, dag, get_current_context, task

log = logging.getLogger("capture_curation")


def _schedule():
    """Cron schedule from CAPTURE_CURATION_SCHEDULE (default hourly); "none" for manual runs only.

    run_immediately: when the DAG is first unpaused, the latest scheduled run starts right away
    instead of waiting for the next slot.
    """
    cron = (os.environ.get("CAPTURE_CURATION_SCHEDULE") or "@hourly").strip()
    if cron.lower() == "none":
        return None
    return CronTriggerTimetable(cron, timezone="UTC", run_immediately=True)


def _context():
    from capture_curation.config import CONN_ID, normalize_prefix
    from capture_curation.store import HookStore
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    prefix = os.environ.get("CAPTURE_CURATION_PREFIX")
    bucket = os.environ.get("B2_BUCKET_NAME")
    if not prefix or not bucket:
        raise RuntimeError("CAPTURE_CURATION_PREFIX and B2_BUCKET_NAME must be set; start Airflow with "
                           "`b2-capture-curation airflow ...` or the Docker Compose setup")
    ctx = get_current_context()
    params = dict(ctx["params"])
    return HookStore(S3Hook(aws_conn_id=CONN_ID), bucket), normalize_prefix(prefix), params, ctx["run_id"]


def _tools() -> dict:
    from importlib.metadata import version

    from capture_curation.captures import need_tool, run_tool

    ffmpeg = run_tool([need_tool("ffmpeg"), "-hide_banner", "-version"]).splitlines()[0]
    return {"ffmpeg": ffmpeg, "mcap": version("mcap"), "apache-airflow": version("apache-airflow"),
            "apache-airflow-providers-amazon": version("apache-airflow-providers-amazon")}


@dag(
    dag_id="capture_curation",
    schedule=_schedule(),
    catchup=False,
    max_active_runs=1,
    tags=["backblaze-b2", "curation"],
    params={
        "dataset": Param("robot-captures", type="string", pattern=r"^[a-z0-9][a-z0-9._-]{0,62}$"),
        "video_fps": Param(10, type="integer", minimum=1),
        "video_width": Param(320, type="integer", minimum=16, multipleOf=2),
        "sample_hz": Param(10.0, type="number", exclusiveMinimum=0),
        "topics": Param(["/camera", "/imu.plot", "/pose-vio"], type="array"),
        "min_duration_s": Param(2.0, type="number", minimum=0),
        "pair_timeout_minutes": Param(60, type="number", minimum=0),
        "keep_staging": Param(False, type="boolean"),
    },
    doc_md=__doc__,
)
def capture_curation():
    @task
    def discover() -> dict:
        from capture_curation import curation

        store, prefix, p, _ = _context()
        return curation.discover(store, prefix, p["dataset"], pair_timeout_minutes=p["pair_timeout_minutes"],
                                 log=log.info)

    @task
    def validate(found: dict) -> list:
        """Returns the valid captures (mapped by transform); the quarantine and filter report goes
        to the "report" XCom for publish."""
        from capture_curation import curation
        from capture_curation.transform import Options

        store, prefix, p, run_id = _context()
        checked = curation.validate(store, prefix, found, Options.from_params(p), run_id, log=log.info)
        get_current_context()["ti"].xcom_push(key="report", value={
            "quarantined": checked["quarantined"], "filtered": checked["filtered"]})
        return checked["valid"]

    @task(map_index_template="{{ capture_id }}")
    def transform(ep: dict) -> dict:
        from capture_curation import curation
        from capture_curation.transform import Options

        store, prefix, p, run_id = _context()
        get_current_context()["capture_id"] = ep["id"]  # names the mapped task in the UI
        return curation.transform(store, prefix, ep, Options.from_params(p), run_id, log=log.info)

    @task(trigger_rule="none_failed")
    def publish(results, checked: dict) -> dict:
        from capture_curation import curation
        from capture_curation.transform import Options

        store, prefix, p, run_id = _context()
        return curation.publish(store, prefix, p["dataset"], list(results or []), checked,
                                Options.from_params(p), run_id, _tools(), keep_staging=p["keep_staging"],
                                log=log.info)

    valid = validate(discover())
    publish(transform.expand(ep=valid), valid["report"])


capture_curation()
