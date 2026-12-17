"""b2-capture-curation: fetch example captures, upload them, run the Airflow DAG and inspect releases.

A sample, not part of the official B2 CLI. Reads B2_* from the environment or ./.env.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import date
from pathlib import Path

from . import captures, config, curation, examples, ledger, runner
from .store import Store, StorageError

DEFAULT_DATASET = "robot-captures"


def say(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def _store(s: config.Settings) -> Store:
    return Store(config.s3_client(s), s.bucket)


def _settings() -> config.Settings:
    config.load_env()
    return config.settings()


# ---------------------------------------------------------------- commands


def cmd_generate(a) -> int:
    out = Path(a.out)
    total = a.episodes + a.corrupt + a.incomplete
    say("Generating %d synthetic capture(s) of %.0f s each into %s (MCAP log + MP4 clip per capture)."
        % (total, a.seconds, out))
    made = captures.generate(out, episodes=a.episodes, corrupt=a.corrupt, incomplete=a.incomplete,
                             seconds=a.seconds, site=a.site, date=a.date, seed=a.seed, start=a.start,
                             progress=lambda n, t, ep, kind: say("  %d of %d: %s (%s)" % (n, t, ep, kind)))
    size = sum(f.stat().st_size for g in made for f in g.files)
    print("Wrote %d captures (%d files, %.1f MB) under %s/%s/%s/" % (len(made), 2 * len(made), size / 1e6, out,
                                                                    a.site, a.date))
    return 0


def _bytes_progress(label: str):
    """Download progress on stderr: one updating line on a terminal, else a line every 10%."""
    tty, shown = sys.stderr.isatty(), [-1]

    def show(done: int, total: int) -> None:
        pct = 100 * done // max(total, 1)
        if tty:
            end = "\n" if done >= total else ""
            print("\r  %s: %.1f of %.1f MB (%d%%)" % (label, done / 1e6, total / 1e6, pct), end=end,
                  file=sys.stderr, flush=True)
        elif pct // 10 > shown[0] // 10 or done >= total and shown[0] < 100:
            say("  %s: %.1f of %.1f MB (%d%%)" % (label, done / 1e6, total / 1e6, pct))
        shown[0] = pct
    return show


def _size(n: int) -> str:
    return "%.1f MB" % (n / 1e6) if n >= 1e6 else "%.1f KB" % (n / 1024)


def build_examples(out: Path) -> examples.Built:
    return examples.build(out, runner.STATE / "downloads", progress=_bytes_progress("downloaded"), say=say)


def cmd_examples(a) -> int:
    out = Path(a.dir)
    say("Writing the example captures under %s: 8 real drone-flight episodes from the TII-RATM dataset "
        "(CC BY 4.0)." % out)
    built = build_examples(out)
    for p, n in built.files:
        print("  %9s  %s" % (_size(n), p))
    total = sum(n for _, n in built.files)
    print("%s %d file%s (%s) under %s" % ("Already up to date:" if built.skipped else "Wrote", len(built.files),
                                         "" if len(built.files) == 1 else "s", _size(total), out))
    return 0


def upload(s: config.Settings, src: Path, prefix: str) -> list[str]:
    """Upload src/<site>/<date>/<file> to <prefix>raw/<site>/<date>/<file>; records each key."""
    files = sorted(p for p in src.rglob("*") if p.is_file() and p.suffix in captures.EXTENSIONS)
    bad = [p for p in files if len(p.relative_to(src).parts) != 3]
    if not files or bad:
        raise ValueError("%s must hold <site>/<date>/<episode>.mcap|.mp4 files%s" % (
            src, " (unexpected path: %s)" % bad[0].relative_to(src) if bad else ""))
    store, total = _store(s), sum(p.stat().st_size for p in files)
    say("Uploading %d file(s), %.1f MB, to %sraw/" % (len(files), total / 1e6, prefix))
    keys, sent = [], 0
    for i, p in enumerate(files, 1):
        rel = "raw/" + "/".join(p.relative_to(src).parts)
        store.upload(prefix + rel, p, "video/mp4" if p.suffix == ".mp4" else "application/octet-stream")
        ledger.add(prefix, [rel])
        keys.append(rel)
        sent += p.stat().st_size
        say("  %d of %d: %s (%d%% of bytes)" % (i, len(files), rel, 100 * sent // max(total, 1)))
    return keys


def cmd_upload(a) -> int:
    s, prefix = _settings(), config.normalize_prefix(a.prefix)
    keys = upload(s, Path(a.src), prefix)
    print("Uploaded %d file(s) under %sraw/" % (len(keys), prefix))
    return 0


def cmd_airflow(a) -> int:
    s = _settings()
    prefix = config.normalize_prefix(a.prefix)
    af = runner.Airflow(s, prefix, schedule=a.schedule, port=a.port)
    args = a.args[1:] if a.args[:1] == ["--"] else a.args
    if not args:
        raise ValueError("give an airflow command, for example: standalone, or dags trigger capture_curation")
    if args[0] == "standalone":
        say("Airflow UI: http://localhost:%d (user admin; password in %s/simple_auth_manager_passwords.json."
            "generated). Task logs go to %sairflow/logs/ in B2. Stop with Ctrl+C." % (af.port, af.home, prefix))
    return af.exec(args)


def run_conf(conf: str | None, topics: str | None) -> dict:
    """The DAG run conf from --conf (a JSON object) and --topics (comma-separated channel names)."""
    out: dict = {}
    if conf is not None:
        try:
            out = json.loads(conf)
        except ValueError as e:
            raise ValueError("--conf is not valid JSON (%s); for example: --conf '{\"sample_hz\": 5}'" % e.msg)
        if not isinstance(out, dict):
            raise ValueError("--conf must be a JSON object of DAG params, for example: --conf '{\"sample_hz\": 5}'")
    if topics is not None:
        if "topics" in out:
            raise ValueError("topics in both --conf and --topics: give them in one place")
        names = [t.strip() for t in topics.split(",") if t.strip()]
        if not names:
            raise ValueError("--topics needs at least one topic, for example: --topics /camera,/imu")
        out["topics"] = names
    return out


def run_once(s: config.Settings, prefix: str, *, scheduled: bool, port: int | None,
             conf: dict | None = None) -> dict:
    af = runner.Airflow(s, prefix, schedule="@hourly" if scheduled else "none", port=port)
    before = {r.get("run_id") for r in af.runs()}
    if scheduled and any(str(r).startswith("scheduled__") for r in before):
        raise ValueError("this prefix already had its first scheduled run, and the next one starts at the top "
                         "of the hour: run without --scheduled to trigger a run through the Airflow CLI")
    try:
        af.start()
        if scheduled:
            say("Waiting for the scheduled run that starts when the DAG is unpaused.")
            run = af.wait(scheduled=True, after=before)
        else:
            rid = af.trigger(conf)
            say("Triggered run %s through the Airflow CLI." % rid)
            run = af.wait(run_id=rid)
        af.pause()
    finally:
        af.stop()
    return run


def print_summary(s: config.Settings, prefix: str, dataset: str, *, verify: bool, as_json: bool = False) -> int:
    store = _store(s)
    m = curation.latest_manifest(store, prefix, dataset)
    if not m:
        print("No release of %s under %sdatasets/ yet." % (dataset, prefix))
        return 1
    checked = None
    if verify:
        say("Downloading the %d file(s) of release v%d to check sizes and SHA-256." % (m["counts"]["files"], m["version"]))
        checked = curation.verify_release(store, prefix, m, progress=lambda i, n, k: say("  %d of %d: %s" % (i, n, k)))
    if as_json:
        print(json.dumps({"version": m["version"], "counts": m["counts"], "quarantined": m["quarantined"],
                          "verify": checked}, indent=2))
    else:
        c = m["counts"]
        print("Release v%d of %s (parent %s), written %s by run %s" % (
            m["version"], dataset, "v%d" % m["parent"] if m["parent"] else "none", m["created_at"], m["run_id"]))
        print("  manifest:   %sdatasets/%s/v%d/manifest.json" % (prefix, dataset, m["version"]))
        print("  episodes:   %d (%d new in this release), %d files" % (c["episodes"], c["new_episodes"], c["files"]))
        print("  quarantined in this run: %d, left out by filters: %d" % (c["quarantined_this_run"],
                                                                          c["filtered_this_run"]))
        for q in m["quarantined"]:
            print("    %s -> raw/quarantine/%s/ (%s: %s)" % (q["id"], q["id"], q["status"], q["reason"]))
        if checked is not None:
            print("  verified:   %d of %d files match the manifest's size and SHA-256" % (
                checked["checked"] - len(checked["mismatched"]), checked["checked"]))
    return 1 if checked and checked["mismatched"] else 0


def cmd_summary(a) -> int:
    s = _settings()
    return print_summary(s, config.normalize_prefix(a.prefix), a.dataset, verify=a.verify, as_json=a.json)


def cmd_run(a) -> int:
    conf = run_conf(a.conf, a.topics)
    if a.scheduled and (a.conf is not None or a.topics is not None):
        raise ValueError("--conf and --topics need a triggered run: scheduled runs take no conf, so run "
                         "without --scheduled")
    s = _settings()
    prefix = config.normalize_prefix(a.prefix)
    if conf:
        say("DAG run conf: %s" % json.dumps(conf, sort_keys=True))
    run = run_once(s, prefix, scheduled=a.scheduled, port=a.port, conf=conf)
    print("Run %s finished: %s" % (run["run_id"], run.get("state")))
    return print_summary(s, prefix, a.dataset, verify=False)


def cmd_demo(a) -> int:
    s = _settings()
    base = config.normalize_prefix(a.prefix or config.DEFAULT_PREFIX_ROOT)
    prefix = config.demo_prefix(base)
    say("Root prefix for this demo: %s" % prefix)
    t0 = time.monotonic()
    work = runner.STATE / "examples"
    say("Preparing the six example captures in %s (the first run downloads an %.0f MB recording)."
        % (work, examples.SOURCE.size / 1e6))
    build_examples(work)
    try:
        upload(s, work / "captures", prefix)
        run = run_once(s, prefix, scheduled=True, port=a.port)
    except BaseException:
        say("The demo stopped. To remove what it wrote so far: b2-capture-curation cleanup --prefix %s" % prefix)
        raise
    print("Scheduled run %s finished: %s (%.0f s since the demo started)" % (run["run_id"], run.get("state"),
                                                                            time.monotonic() - t0))
    rc = print_summary(s, prefix, DEFAULT_DATASET, verify=True)
    print("Task logs: b2-capture-curation logs --prefix %s" % prefix)
    print("Remove everything this demo wrote: b2-capture-curation cleanup --prefix %s" % prefix)
    return rc


def cmd_logs(a) -> int:
    s = _settings()
    prefix = config.normalize_prefix(a.prefix)
    store = _store(s)
    objs = sorted(store.list(prefix + "airflow/logs/"), key=lambda o: o["LastModified"])
    if a.task:
        objs = [o for o in objs if "/task_id=%s/" % a.task in o["Key"]]
    if not objs:
        print("No task logs under %sairflow/logs/%s." % (prefix, " for task %s" % a.task if a.task else ""))
        return 1
    if a.task:
        o = objs[-1]
        print("== %s" % o["Key"][len(prefix):])
        for line in store.get_bytes(o["Key"]).decode("utf-8", "replace").splitlines():
            print(_log_line(line))
        return 0
    for o in objs:
        print("%8d  %s" % (o["Size"], o["Key"][len(prefix):]))
    return 0


_SIGNED_QUERY = re.compile(r"(https?://[^\s?]+)\?\S*")


def _safe(text: str, limit: int = 600) -> str:
    """Drop URL query strings (a signed URL's credential and signature) and cap the length."""
    text = _SIGNED_QUERY.sub(r"\1?<query hidden>", str(text))
    return text if len(text) <= limit else text[:limit] + "..."


def _log_line(line: str) -> str:
    """Airflow 3 task logs are JSON lines; show time, level and message.

    For an error line, also the exception type and message from `error_detail`, and where it
    was raised (file name, line and function of the last frame, without the local path).
    """
    try:
        rec = json.loads(line)
        out = "%s %-7s %s" % (rec.get("timestamp", "")[11:19], rec.get("level", ""), rec.get("event", ""))
    except (ValueError, AttributeError):
        return line
    details = rec.get("error_detail") if str(rec.get("level", "")).lower() in ("error", "critical") else None
    for i, exc in enumerate(details if isinstance(details, list) else []):
        if not isinstance(exc, dict):
            continue
        out += "\n    %s%s: %s" % ("caused by " if i else "", exc.get("exc_type", "Exception"),
                                    _safe(exc.get("exc_value", "")))
        frames = exc.get("frames") or []
        if frames and isinstance(frames[-1], dict):
            f = frames[-1]
            out += "\n      at %s:%s in %s" % (str(f.get("filename", "")).rsplit("/", 1)[-1], f.get("lineno", "?"),
                                              f.get("name", "?"))
    return out


def cmd_cleanup(a) -> int:
    s = _settings()
    prefix = config.normalize_prefix(a.prefix)
    rec = ledger.load(prefix)
    if rec is None:
        raise ValueError("no record of %s on this machine: cleanup removes only what `demo` or `upload` wrote "
                         "from this folder (.local/capture-curation/)" % prefix)
    client = config.s3_client(s)
    targets = []
    for rel in rec["uploaded"]:
        targets += [v for v in _versions(client, s.bucket, prefix + rel) if v[0] == prefix + rel]
    for sub in ("raw/quarantine/", "staging/", "datasets/", "airflow/logs/"):
        targets += _versions(client, s.bucket, prefix + sub)
    say("Deleting %d object version(s) under %s: the uploaded raw captures and everything the DAG wrote." % (
        len(targets), prefix))
    for i, (key, vid) in enumerate(targets, 1):
        try:
            client.delete_object(Bucket=s.bucket, Key=key, VersionId=vid)
        except Exception as e:  # noqa: BLE001 - reported per key, secret-safe
            raise StorageError("delete failed for %s (%s); see %s" % (key, type(e).__name__, config.SETUP_DOC))
        if i % 25 == 0 or i == len(targets):
            say("  %d of %d" % (i, len(targets)))
    ledger.forget(prefix)
    runner.forget(prefix)
    print("Deleted %d object version(s) under %s." % (len(targets), prefix))
    return 0


def _versions(client, bucket: str, prefix: str) -> list[tuple[str, str]]:
    out = []
    try:
        for page in client.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
            out += [(v["Key"], v["VersionId"]) for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code", type(e).__name__)
        if code == "AccessDenied":
            raise StorageError("B2 refused access (AccessDenied) under %s; see %s" % (prefix, config.SETUP_DOC))
        raise StorageError("listing %s failed (%s)" % (prefix, code))
    return out


# ---------------------------------------------------------------- parser


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="b2-capture-curation", description=__doc__.split("\n")[0])
    p.add_argument("--version", action="version", version="%(prog)s 0.1.0")
    sub = p.add_subparsers(dest="cmd", required=True)

    def prefix_arg(sp, required=True):
        sp.add_argument("--prefix", required=required,
                        help="root prefix in the bucket for raw/, staging/, datasets/ and airflow/logs/")

    ex = sub.add_parser("examples", help="download the example recording and split it into 8 captures")
    ex.add_argument("dir", nargs="?", default="examples",
                    help="output folder (default examples): captures/ and captures-next/ go under it")
    ex.set_defaults(fn=cmd_examples)

    g = sub.add_parser("generate", help="write synthetic MCAP + MP4 captures for load tests, including bad ones")
    g.add_argument("out", help="output folder; captures go to <out>/<site>/<date>/")
    g.add_argument("--episodes", type=int, default=4, help="good captures (default 4)")
    g.add_argument("--corrupt", type=int, default=1, help="captures with a garbled MCAP log (default 1)")
    g.add_argument("--incomplete", type=int, default=1, help="captures with a truncated MP4 (default 1)")
    g.add_argument("--seconds", type=float, default=4.0, help="length of each capture (default 4)")
    g.add_argument("--site", default="site-a")
    g.add_argument("--date", default=date.today().isoformat(), help="YYYY-MM-DD (default today)")
    g.add_argument("--seed", type=int, default=7)
    g.add_argument("--start", type=int, default=0, help="first episode number minus one (default 0)")
    g.set_defaults(fn=cmd_generate)

    u = sub.add_parser("upload", help="upload <site>/<date>/ captures to <prefix>raw/")
    u.add_argument("src")
    prefix_arg(u)
    u.set_defaults(fn=cmd_upload)

    d = sub.add_parser("demo", help="upload the example captures, run one scheduled cycle and print the release")
    d.add_argument("--prefix", help="base prefix; the demo writes under <base>demo-<UTC timestamp>/ "
                                    "(default %s/)" % config.DEFAULT_PREFIX_ROOT)
    d.add_argument("--port", type=int, help="Airflow API server port (default 8080, or a free one)")
    d.set_defaults(fn=cmd_demo)

    r = sub.add_parser("run", help="start Airflow, run the DAG once (CLI trigger or scheduled), stop")
    prefix_arg(r)
    r.add_argument("--scheduled", action="store_true",
                   help="wait for the scheduled run instead of triggering one (first run per prefix only)")
    r.add_argument("--dataset", default=DEFAULT_DATASET)
    r.add_argument("--conf", metavar="JSON",
                   help="DAG params for this run as a JSON object, for example '{\"sample_hz\": 5}' "
                        "(not with --scheduled)")
    r.add_argument("--topics", metavar="A,B,C",
                   help="MCAP channels a capture must have and the curated log keeps, comma-separated; "
                        "sets the topics param (not with --scheduled)")
    r.add_argument("--port", type=int)
    r.set_defaults(fn=cmd_run)

    af = sub.add_parser("airflow", help="any airflow command with this sample's B2 configuration")
    prefix_arg(af)
    af.add_argument("--schedule", help="cron for the DAG (default @hourly; 'none' for manual runs only)")
    af.add_argument("--port", type=int)
    af.add_argument("args", nargs=argparse.REMAINDER, help="for example: standalone")
    af.set_defaults(fn=cmd_airflow)

    sm = sub.add_parser("summary", help="print the latest release and its manifest counts")
    prefix_arg(sm)
    sm.add_argument("--dataset", default=DEFAULT_DATASET)
    sm.add_argument("--verify", action="store_true", help="download every file and check its SHA-256")
    sm.add_argument("--json", action="store_true")
    sm.set_defaults(fn=cmd_summary)

    lg = sub.add_parser("logs", help="list task logs in B2, or print the newest log of one task")
    prefix_arg(lg)
    lg.add_argument("--task", help="discover, validate, transform or publish")
    lg.set_defaults(fn=cmd_logs)

    c = sub.add_parser("cleanup", help="delete what demo/upload and the DAG wrote under a prefix")
    prefix_arg(c)
    c.set_defaults(fn=cmd_cleanup)
    return p


def main(argv: list[str] | None = None) -> int:
    a = parser().parse_args(argv)
    try:
        return a.fn(a)
    except (config.ConfigError, StorageError, examples.DownloadError, runner.AirflowError, captures.ToolMissing,
            ValueError) as e:
        print("error: %s" % e, file=sys.stderr)
        # Exit codes callers can tell apart: 2 configuration or usage, 3 B2 or the examples download,
        # 4 Airflow, 5 FFmpeg missing.
        for kind, code in ((StorageError, 3), (examples.DownloadError, 3), (runner.AirflowError, 4),
                           (captures.ToolMissing, 5)):
            if isinstance(e, kind):
                return code
        return 2
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
