"""Start Airflow standalone for one root prefix, wait for a DAG run, and stop it."""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from .config import Settings, airflow_env, normalize_prefix

DAG_ID = "capture_curation"
STATE = Path(".local") / "capture-curation"


class AirflowError(Exception):
    """Airflow did not start, or a run failed or timed out."""


def slug(prefix: str) -> str:
    return normalize_prefix(prefix).rstrip("/").replace("/", "__")


def home_for(prefix: str) -> Path:
    return (STATE / "airflow" / slug(prefix)).resolve()


def forget(prefix: str) -> None:
    """Remove the local Airflow home and generated captures of a prefix (after cleanup)."""
    for d in (home_for(prefix), (STATE / "captures" / slug(prefix)).resolve()):
        shutil.rmtree(d, ignore_errors=True)


def free_port(preferred: int = 8080) -> int:
    for port in (preferred, 0):
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
                return s.getsockname()[1]
            except OSError:
                continue
    raise AirflowError("no free local port for the Airflow API server")


class Airflow:
    """Airflow for one root prefix: its own AIRFLOW_HOME under .local/capture-curation/airflow/."""

    def __init__(self, s: Settings, prefix: str, *, schedule: str | None = None, port: int | None = None,
                 say=None):
        self.prefix = normalize_prefix(prefix)
        self.home = home_for(self.prefix)
        self.home.mkdir(parents=True, exist_ok=True)
        self.port = port or free_port()
        self.env = dict(os.environ)
        self.env.update(airflow_env(s, self.prefix, self.home, schedule=schedule, port=self.port))
        self.say = say or (lambda m: print(m, file=sys.stderr, flush=True))
        self.proc: subprocess.Popen | None = None

    def cli(self, *args: str, timeout: int = 180, check: bool = True) -> subprocess.CompletedProcess:
        r = subprocess.run([sys.executable, "-m", "airflow", *args], env=self.env, capture_output=True,
                           text=True, timeout=timeout)
        if check and r.returncode:
            tail = " | ".join((r.stderr or r.stdout).strip().splitlines()[-2:])
            raise AirflowError("airflow %s failed (exit %d): %s" % (" ".join(args[:2]), r.returncode, tail[-400:]))
        return r

    def exec(self, args: list[str]) -> int:
        """Run any airflow command in the foreground with this sample's configuration."""
        return subprocess.call([sys.executable, "-m", "airflow", *args], env=self.env)

    def start(self, timeout: int = 300) -> None:
        log_path = self.home / "standalone.log"
        if not shutil.which("airflow", path=self.env.get("PATH")):
            raise AirflowError("the `airflow` command is not on PATH for Airflow standalone, which starts its "
                               "components with it; reinstall the sample (`uv tool install ...` or `make setup`)")
        self.say("Starting Airflow standalone (API server on http://localhost:%d, scheduler, DAG processor); "
                 "starting takes about 30 seconds. Output: %s"
                 % (self.port, log_path))
        start_at = log_path.stat().st_size if log_path.exists() else 0
        logf = open(log_path, "ab")
        self.proc = subprocess.Popen([sys.executable, "-m", "airflow", "standalone"], env=self.env, stdout=logf,
                                     stderr=subprocess.STDOUT, start_new_session=True)
        t0, last_note = time.monotonic(), time.monotonic()
        while time.monotonic() - t0 < timeout:
            if self.proc.poll() is not None:
                raise AirflowError("Airflow standalone exited (code %s): %s; see %s" % (
                    self.proc.returncode, standalone_error(log_path, start_at) or "no error line", log_path))
            err = standalone_error(log_path, start_at)
            if err:
                self.stop()
                raise AirflowError("Airflow standalone failed to start a component: %s; see %s" % (err, log_path))
            # `dags unpause` exits 0 even before the DAG processor has stored the DAG, so the
            # state is read back before going on.
            self.cli("dags", "unpause", DAG_ID, "-o", "json", check=False, timeout=120)
            if self.is_paused() is False:
                self.say("Airflow is up after %.0f s; DAG %s is unpaused." % (time.monotonic() - t0, DAG_ID))
                return
            if time.monotonic() - last_note >= 10:
                self.say("  still starting Airflow (%.0f s)" % (time.monotonic() - t0))
                last_note = time.monotonic()
            time.sleep(5)
        self.stop()
        raise AirflowError("Airflow did not load DAG %s within %d s; see %s" % (DAG_ID, timeout, log_path))

    def stop(self) -> None:
        if not self.proc or self.proc.poll() is not None:
            return
        self.say("Stopping Airflow.")
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
            self.proc.wait(timeout=60)
        except (subprocess.TimeoutExpired, ProcessLookupError):
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.proc.wait(timeout=30)

    def runs(self) -> list[dict]:
        r = self.cli("dags", "list-runs", DAG_ID, "-o", "json", check=False, timeout=120)
        try:
            return json.loads(r.stdout or "[]") if r.returncode == 0 else []
        except ValueError:
            return []

    def is_paused(self) -> bool | None:
        """True or False once the DAG is stored in Airflow's database, None before."""
        r = self.cli("dags", "details", DAG_ID, "-o", "json", check=False, timeout=120)
        try:
            d = json.loads(r.stdout) if r.returncode == 0 else None
        except ValueError:
            return None
        d = d[0] if isinstance(d, list) and d else d
        if not isinstance(d, dict) or "is_paused" not in d:
            return None
        return str(d["is_paused"]).lower() == "true"

    def pause(self) -> None:
        self.cli("dags", "pause", DAG_ID, check=False)

    def trigger(self, conf: dict | None = None) -> str:
        """Start a run through the Airflow CLI, with DAG params in `conf`; returns its run id."""
        rid = "manual__" + datetime.now(timezone.utc).isoformat()
        extra = ("--conf", json.dumps(conf)) if conf else ()
        self.cli("dags", "trigger", DAG_ID, "--run-id", rid, *extra)
        return rid

    def failed_tasks(self, run_id: str) -> list[str]:
        """Task ids that failed in a run, in DAG order as Airflow lists them; [] if unknown."""
        r = self.cli("tasks", "states-for-dag-run", DAG_ID, run_id, "-o", "json", check=False, timeout=120)
        try:
            rows = json.loads(r.stdout or "[]") if r.returncode == 0 else []
        except ValueError:
            return []
        out = []
        for row in rows if isinstance(rows, list) else []:
            if isinstance(row, dict) and row.get("state") == "failed" and row.get("task_id") not in out:
                out.append(row["task_id"])
        return out

    def wait(self, *, run_id: str | None = None, scheduled: bool = False, after: set | None = None,
             timeout: int = 900) -> dict:
        """Wait until the given run (or the first scheduled run not in `after`) finishes."""
        t0, seen_state, last_note = time.monotonic(), None, time.monotonic()
        while time.monotonic() - t0 < timeout:
            if self.proc and self.proc.poll() is not None:
                raise AirflowError("Airflow standalone exited (code %s) while waiting for the run; see %s"
                                   % (self.proc.returncode, self.home / "standalone.log"))
            state, rid, found = None, run_id, {}
            for run in self.runs():
                r = run.get("run_id") or run.get("dag_run_id")
                if run_id and r != run_id:
                    continue
                if scheduled and not str(r).startswith("scheduled__"):
                    continue
                if after and r in after:
                    continue
                rid, state, found = r, run.get("state"), run
                break
            elapsed = time.monotonic() - t0
            if state != seen_state or time.monotonic() - last_note >= 10:
                self.say("Run %s: %s (%.0f s)" % (rid or "not created yet", state or "waiting", elapsed))
                seen_state, last_note = state, time.monotonic()
            if state in ("success", "failed"):
                if state == "failed":
                    failed = self.failed_tasks(rid)
                    raise AirflowError(
                        "run %s failed%s; see why with: b2-capture-curation logs --prefix %s --task %s "
                        "(task logs are in B2 under %sairflow/logs/ and in %s/logs)"
                        % (rid, " in task %s" % ", ".join(failed) if failed else "", self.prefix,
                           failed[0] if failed else "<task>", self.prefix, self.home))
                return dict(found, run_id=rid)
            time.sleep(5)
        raise AirflowError("no finished run within %d s" % timeout)


_EXC = re.compile(r"^([A-Za-z_][\w.]*(?:Error|Exception)): (.*)$")


def standalone_error(log_path: Path, start: int = 0) -> str:
    """The first exception line `airflow standalone` itself printed (component log lines carry a
    `name |` prefix and are not matched)."""
    try:
        with open(log_path, "rb") as f:
            f.seek(start)
            text = f.read().decode("utf-8", "replace")
    except OSError:
        return ""
    for line in text.splitlines():
        m = _EXC.match(line.rstrip("\r"))
        if m:
            return "%s: %s" % (m.group(1), m.group(2)[:200])
    return ""
