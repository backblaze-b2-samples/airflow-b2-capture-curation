"""Settings, the B2 S3 client and the Airflow connection, built in one place.

Every storage client this sample uses comes from here: `s3_client()` for the CLI's own boto3
client, and `airflow_connection()` for the Airflow connection that both the DAG's S3Hook and
Airflow remote task logging use. Both set the same user agent and the endpoint derived from
B2_REGION.
"""
from __future__ import annotations

import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

USER_AGENT_EXTRA = "b2ai-airflow-capture-curation"
CONN_ID = "b2_default"
DEFAULT_PREFIX_ROOT = "airflow-b2-capture-curation"
REQUIRED = ("B2_APPLICATION_KEY_ID", "B2_APPLICATION_KEY", "B2_BUCKET_NAME", "B2_REGION")
SETUP_DOC = "docs/setup-b2.md#if-it-does-not-work"

# botocore settings shared by every client. B2 accepts checksums only when an operation needs
# them, so request and response checksums are computed "when_required".
BOTO_CONFIG = {
    "user_agent_extra": USER_AGENT_EXTRA,
    "signature_version": "s3v4",
    "request_checksum_calculation": "when_required",
    "response_checksum_validation": "when_required",
    "retries": {"max_attempts": 5, "mode": "standard"},
}

_REGION = re.compile(r"^[a-z]{2}-[a-z]+-\d{3}$")
_PREFIX = re.compile(r"^[A-Za-z0-9._\-/]+/$")


class ConfigError(Exception):
    """Missing or invalid configuration. The message never contains a secret."""


@dataclass(frozen=True)
class Settings:
    key_id: str
    key: str
    bucket: str
    region: str

    @property
    def endpoint_url(self) -> str:
        return endpoint_for(self.region)

    def __repr__(self) -> str:  # never print the secret
        return "Settings(bucket=<set>, region=%r)" % self.region


def endpoint_for(region: str) -> str:
    if not _REGION.match(region or ""):
        raise ConfigError(
            "B2_REGION must be the part of your bucket's S3 endpoint between 's3.' and "
            "'.backblazeb2.com' (three parts, ending in three digits); see %s" % SETUP_DOC
        )
    return "https://s3.%s.backblazeb2.com" % region


def read_dotenv(path: Path) -> dict[str, str]:
    """KEY=VALUE lines of a .env file; comments and blank lines are skipped."""
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return values
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        values[k.strip()] = v
    return values


def load_env(cwd: Path | None = None) -> None:
    """Fill unset B2_* variables from a .env in the current directory (shell values win)."""
    for k, v in read_dotenv((cwd or Path.cwd()) / ".env").items():
        if k.startswith("B2_") and not os.environ.get(k):
            os.environ[k] = v


def settings(env: dict[str, str] | None = None) -> Settings:
    env = os.environ if env is None else env
    missing = [k for k in REQUIRED if not env.get(k)]
    if missing:
        raise ConfigError(
            "missing %s: copy .env.example to .env in this folder and fill it in, or export the "
            "variables; see %s" % (", ".join(missing), SETUP_DOC)
        )
    s = Settings(env["B2_APPLICATION_KEY_ID"], env["B2_APPLICATION_KEY"], env["B2_BUCKET_NAME"],
                 env["B2_REGION"])
    endpoint_for(s.region)
    return s


def normalize_prefix(prefix: str) -> str:
    """A root prefix: no leading slash, ending in exactly one slash, no '..' segments."""
    p = (prefix or "").strip().lstrip("/")
    if p and not p.endswith("/"):
        p += "/"
    if not p or not _PREFIX.match(p) or ".." in p.split("/") or "//" in p:
        raise ConfigError("invalid prefix %r: use letters, digits, '.', '_', '-' and '/', for "
                          "example %s/my-first-run/" % (prefix, DEFAULT_PREFIX_ROOT))
    return p


def demo_prefix(base: str = DEFAULT_PREFIX_ROOT + "/", now: datetime | None = None) -> str:
    """A fresh root for one demo: <base>demo-<UTC timestamp>/."""
    now = now or datetime.now(timezone.utc)
    return normalize_prefix(base) + "demo-%s/" % now.strftime("%Y%m%dT%H%M%SZ")


def s3_client(s: Settings):
    """The CLI's own boto3 S3 client (uploads, checks and cleanup)."""
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=s.endpoint_url,
        region_name=s.region,
        aws_access_key_id=s.key_id,
        aws_secret_access_key=s.key,
        config=Config(**BOTO_CONFIG),
    )


def airflow_connection(s: Settings) -> dict:
    """The Airflow AWS connection for B2: endpoint and user agent go in the extras.

    Airflow's amazon provider turns `endpoint_url` into the client endpoint and `config_kwargs`
    into botocore's Config, for the DAG's S3Hook and for the S3 remote task log handler alike.
    """
    return {
        "conn_type": "aws",
        "login": s.key_id,
        "password": s.key,
        "extra": {
            "endpoint_url": s.endpoint_url,
            "region_name": s.region,
            "config_kwargs": dict(BOTO_CONFIG),
        },
    }


def airflow_env(s: Settings, prefix: str, home: Path, *, schedule: str | None = None,
                port: int | None = None, dags_folder: Path | None = None) -> dict[str, str]:
    """Environment variables that configure Airflow for this sample (secrets included).

    The returned mapping is passed to Airflow processes only; never print it.
    """
    prefix = normalize_prefix(prefix)
    dags = dags_folder or Path(__file__).resolve().parent / "dags"
    env = {
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(dags),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
        "AIRFLOW__LOGGING__REMOTE_LOGGING": "True",
        "AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER": "s3://%s/%sairflow/logs" % (s.bucket, prefix),
        "AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID": CONN_ID,
        "AIRFLOW__LOGGING__DELETE_LOCAL_LOGS": "False",
        "AIRFLOW_CONN_" + CONN_ID.upper(): json.dumps(airflow_connection(s)),
        "CAPTURE_CURATION_PREFIX": prefix,
        "B2_BUCKET_NAME": s.bucket,
        "B2_REGION": s.region,
    }
    if schedule:
        env["CAPTURE_CURATION_SCHEDULE"] = schedule
    # `airflow standalone` starts its components as `airflow ...` from PATH. After
    # `uv tool install` or `uvx`, this interpreter's bin folder (which holds that `airflow`) is
    # not on PATH, so it goes first. Not resolved: a venv's python is a symlink.
    bin_dir = os.path.dirname(sys.executable)
    env["PATH"] = os.pathsep.join([bin_dir] + [p for p in os.environ.get("PATH", "").split(os.pathsep)
                                               if p and p != bin_dir])
    # The API server and UI listen on this machine only; the Docker image sets 0.0.0.0 so the
    # published port (bound to 127.0.0.1 on the host) reaches it.
    env["AIRFLOW__API__HOST"] = os.environ.get("AIRFLOW__API__HOST") or "127.0.0.1"
    if port:
        env["AIRFLOW__API__PORT"] = str(port)
        env["AIRFLOW__API__BASE_URL"] = "http://localhost:%d" % port
    if os.uname().sysname == "Darwin":
        # Forked Airflow workers on macOS crash in Objective-C runtime and proxy lookups
        # without these two settings.
        env["OBJC_DISABLE_INITIALIZE_FORK_SAFETY"] = "YES"
        env["no_proxy"] = "*"
    return env
