"""Discover, validate, transform and publish: the work behind each DAG task.

Every function takes a Store and the root prefix, so the DAG runs it through Airflow's S3Hook
and the tests run it against an in-memory store. Keys below are relative to the root prefix:

  raw/<site>/<date>/<episode>.mcap|.mp4      captures (read only, never changed or removed)
  raw/quarantine/<site>/<date>/<episode>/    copies of a bad capture, then quarantine.json
  staging/<run-id>/<site>/<date>/<episode>/  transformed files of one run
  datasets/<name>/v<n>/episodes/...          a release's files, then manifest.json (last)
  airflow/logs/                              task logs (Airflow remote logging)
"""
from __future__ import annotations

import json
import re
import shutil
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import captures
from .store import Store
from .transform import Options, downsample_mcap, file_digests, select, sha256_file, transcode_video

MANIFEST = "manifest.json"
QUARANTINE_RECORD = "quarantine.json"
FORMAT = "airflow-b2-capture-curation/manifest@1"
_VERSION = re.compile(r"/v(\d+)/$")
_DATASET = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")


class Interrupted(Exception):
    """Raised by tests to stop a publish part-way, as a killed worker would."""


def check_dataset(name: str) -> str:
    if not _DATASET.match(name or ""):
        raise ValueError("dataset name must be lowercase letters, digits, '.', '_' or '-'")
    return name


def run_slug(run_id: str) -> str:
    """An Airflow run id as a safe key segment (scheduled__2026-01-01T00:00:00+00:00 -> ...)."""
    return re.sub(r"[^A-Za-z0-9._-]+", "-", run_id).strip("-") or "run"


def _rel(prefix: str, key: str) -> str:
    return key[len(prefix):] if key.startswith(prefix) else key


def parse_raw(rel: str):
    """('site', 'date', 'episode', '.ext') for raw/<site>/<date>/<episode>.<mcap|mp4>, else None."""
    parts = rel.split("/")
    if len(parts) != 4 or parts[0] != "raw" or parts[1] == "quarantine":
        return None
    site, date, name = parts[1], parts[2], parts[3]
    stem, dot, ext = name.rpartition(".")
    ext = "." + ext.lower()
    if not dot or ext not in captures.EXTENSIONS:
        return None
    if not (captures.valid_name(site) and captures.valid_date(date) and captures.valid_name(stem)):
        return None
    return site, date, stem, ext


# ---------------------------------------------------------------- releases


def versions(store: Store, prefix: str, dataset: str) -> list[int]:
    """Every v<n> folder under datasets/<name>/, published or not."""
    out = []
    for d in store.list_dirs("%sdatasets/%s/" % (prefix, dataset)):
        m = _VERSION.search(d)
        if m:
            out.append(int(m.group(1)))
    return sorted(out)


def latest_manifest(store: Store, prefix: str, dataset: str) -> dict | None:
    """The newest release: the highest v<n> that has a manifest. A folder without one is not a release."""
    for n in reversed(versions(store, prefix, dataset)):
        key = "%sdatasets/%s/v%d/%s" % (prefix, dataset, n, MANIFEST)
        if store.exists(key):
            return json.loads(store.get_bytes(key))
    return None


# ---------------------------------------------------------------- discover


def discover(store: Store, prefix: str, dataset: str, *, pair_timeout_minutes: float = 60,
             now: datetime | None = None, log=print) -> dict:
    """New captures under raw/: complete pairs ready to validate, and pairs missing a file.

    A capture is new until a release manifest lists it (published or filtered) or a quarantine
    record exists for it. A pair missing a file waits `pair_timeout_minutes` for its partner,
    then goes to quarantine as incomplete.
    """
    check_dataset(dataset)
    now = now or datetime.now(timezone.utc)
    groups: dict[str, dict] = {}
    ignored = 0
    for obj in store.list(prefix + "raw/"):
        rel = _rel(prefix, obj["Key"])
        if rel.startswith("raw/quarantine/"):
            continue
        parsed = parse_raw(rel)
        if not parsed:
            ignored += 1
            continue
        site, date, ep, ext = parsed
        g = groups.setdefault("%s/%s/%s" % (site, date, ep),
                              {"id": "%s/%s/%s" % (site, date, ep), "site": site, "date": date,
                               "episode": ep, "files": {}})
        g["files"][ext] = {"key": rel, "size": obj["Size"], "etag": obj.get("ETag", "").strip('"'),
                           "last_modified": obj["LastModified"].isoformat()}
    quarantined = {_rel(prefix, o["Key"])[len("raw/quarantine/"):-len("/" + QUARANTINE_RECORD)]
                   for o in store.list(prefix + "raw/quarantine/") if o["Key"].endswith("/" + QUARANTINE_RECORD)}
    manifest = latest_manifest(store, prefix, dataset)
    done = set()
    if manifest:
        done |= {e["id"] for e in manifest.get("episodes", [])}
        done |= {e["id"] for e in manifest.get("filtered", [])}
    ready, missing, waiting = [], [], []
    for gid in sorted(groups):
        g = groups[gid]
        if gid in done or gid in quarantined:
            continue
        if all(ext in g["files"] for ext in captures.EXTENSIONS):
            ready.append(g)
            continue
        newest = max(datetime.fromisoformat(f["last_modified"]) for f in g["files"].values())
        if now - newest >= timedelta(minutes=pair_timeout_minutes):
            lacking = [x for x in captures.EXTENSIONS if x not in g["files"]]
            missing.append(dict(g, reason="missing %s file" % ", ".join(lacking)))
        else:
            waiting.append(gid)
    result = {"ready": ready, "missing_pair": missing, "waiting": waiting,
              "release": manifest["version"] if manifest else 0,
              "already_done": len(done & set(groups)) + len(quarantined & set(groups)), "ignored": ignored}
    log("discover: %d new capture(s) ready, %d missing a file, %d waiting for their pair, %d already "
        "curated or quarantined, %d unrecognized key(s); latest release v%d"
        % (len(ready), len(missing), len(waiting), result["already_done"], ignored, result["release"]))
    return result


# ---------------------------------------------------------------- validate and quarantine


def _etag(head: dict | None) -> str:
    return (head or {}).get("ETag", "").strip('"')


def check_copy(store: Store, dest: str, size: int, md5: str | None, prefix: str) -> None:
    """Fail unless the object at dest has this size and, when the MD5 is known, this content.

    A single-request CopyObject writes an object whose ETag is the MD5 of its content, whatever
    the source's ETag was: the source may be a multipart upload ("<hex>-<parts>"), so the copy is
    compared with the MD5 of the bytes, never with the source's ETag.
    """
    head = store.head(dest)
    if not head or head["ContentLength"] != size or (md5 and _etag(head) != md5):
        raise RuntimeError("copy check failed for %s: size or content (MD5 ETag) differs from its source"
                           % _rel(prefix, dest))


def quarantine(store: Store, prefix: str, ep: dict, status: str, reason: str, run_id: str,
               hashes: dict | None = None, md5s: dict | None = None) -> None:
    """Copy the capture's files under raw/quarantine/, check each copy, then write its record.

    Raw stays as is. Each copy must match the source's size and MD5: the MD5 computed when the
    capture was downloaded, else the source's ETag when it is single-part (a multipart ETag is
    not an MD5, so a capture never downloaded and uploaded multipart is checked by size).
    """
    qdir = "%sraw/quarantine/%s/" % (prefix, ep["id"])
    files = []
    for ext, f in sorted(ep["files"].items()):
        dest = qdir + f["key"].rsplit("/", 1)[1]
        store.copy(dest, prefix + f["key"])
        src_etag = f.get("etag", "")
        md5 = (md5s or {}).get(ext) or (src_etag if src_etag and "-" not in src_etag else None)
        check_copy(store, dest, f["size"], md5, prefix)
        files.append({"source": f["key"], "copy": _rel(prefix, dest), "size": f["size"],
                      "sha256": (hashes or {}).get(ext)})
    record = {"id": ep["id"], "status": status, "reason": reason, "run_id": run_id,
              "quarantined_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "files": files}
    store.put_bytes(qdir + QUARANTINE_RECORD, json.dumps(record, indent=2).encode())


def validate(store: Store, prefix: str, found: dict, opts: Options, run_id: str, *, log=print) -> dict:
    """Check every new capture; quarantine bad ones and leave out those the filters reject."""
    valid, bad, filtered = [], [], []
    for ep in found.get("missing_pair", []):
        quarantine(store, prefix, ep, "incomplete", ep["reason"], run_id)
        bad.append({"id": ep["id"], "status": "incomplete", "reason": ep["reason"]})
        log("validate: %s quarantined (incomplete: %s)" % (ep["id"], ep["reason"]))
    ready = found.get("ready", [])
    for n, ep in enumerate(ready, 1):
        with tempfile.TemporaryDirectory(prefix="curation-") as tmp:
            paths = {ext: store.download(prefix + f["key"], Path(tmp) / ("capture" + ext))
                     for ext, f in ep["files"].items()}
            digests = {ext: file_digests(p) for ext, p in paths.items()}
            hashes = {ext: d[0] for ext, d in digests.items()}
            md5s = {ext: d[1] for ext, d in digests.items()}
            mc, mp = captures.check_mcap(paths[".mcap"]), captures.check_mp4(paths[".mp4"])
        problems = [c for c in (mc, mp) if not c.ok]
        if problems:
            status = "corrupt" if any(c.status == "corrupt" for c in problems) else "incomplete"
            reason = "; ".join(c.reason for c in problems)
            quarantine(store, prefix, ep, status, reason, run_id, hashes, md5s)
            bad.append({"id": ep["id"], "status": status, "reason": reason})
            log("validate %d/%d: %s quarantined (%s: %s)" % (n, len(ready), ep["id"], status, reason))
            continue
        why = select(mc.info, opts)
        if why:
            filtered.append({"id": ep["id"], "reason": why})
            log("validate %d/%d: %s left out (%s)" % (n, len(ready), ep["id"], why))
            continue
        for ext in hashes:
            ep["files"][ext]["sha256"] = hashes[ext]
        valid.append(dict(ep, log_info=mc.info, video_info=mp.info))
        log("validate %d/%d: %s ok (%.1f s, %d messages)" % (n, len(ready), ep["id"],
                                                             mc.info["duration_s"], mc.info["messages"]))
    log("validate: %d valid, %d quarantined, %d left out by filters" % (len(valid), len(bad), len(filtered)))
    return {"valid": valid, "quarantined": bad, "filtered": filtered}


# ---------------------------------------------------------------- transform


def transform(store: Store, prefix: str, ep: dict, opts: Options, run_id: str, *, log=print) -> dict:
    """Curate one capture into staging/<run-id>/: a re-encoded clip and a downsampled log."""
    sdir = "%sstaging/%s/%s/" % (prefix, run_slug(run_id), ep["id"])
    tmp = Path(tempfile.mkdtemp(prefix="curation-"))
    try:
        src_mp4 = store.download(prefix + ep["files"][".mp4"]["key"], tmp / "in.mp4")
        src_mcap = store.download(prefix + ep["files"][".mcap"]["key"], tmp / "in.mcap")
        out_mp4, out_mcap = tmp / "camera.mp4", tmp / "log.mcap"
        transcode_video(src_mp4, out_mp4, opts)
        stats = downsample_mcap(src_mcap, out_mcap, opts)
        video = captures.check_mp4(out_mp4)
        files = []
        for name, path, ctype in (("camera.mp4", out_mp4, "video/mp4"), ("log.mcap", out_mcap, "application/octet-stream")):
            key = sdir + name
            store.upload(key, path, ctype)
            sha, md5 = file_digests(path)
            files.append({"name": name, "staging": _rel(prefix, key), "size": path.stat().st_size,
                          "sha256": sha, "md5": md5})
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    log("transform: %s -> %s (%s, %d messages kept)" % (ep["id"], _rel(prefix, sdir), ", ".join(
        "%s %d B" % (f["name"], f["size"]) for f in files), stats["messages"]))
    return {"id": ep["id"], "files": files,
            "source": {ext[1:]: {k: f[k] for k in ("key", "size", "sha256") if k in f}
                       for ext, f in ep["files"].items()},
            "stats": {"duration_s": ep.get("log_info", {}).get("duration_s"),
                      "messages_in": ep.get("log_info", {}).get("messages"), "messages_out": stats["messages"],
                      "video": {k: video.info.get(k) for k in ("codec", "width", "height", "duration_s")}}}


# ---------------------------------------------------------------- publish


def publish(store: Store, prefix: str, dataset: str, results: list[dict], checked: dict, opts: Options,
            run_id: str, tools: dict, *, keep_staging: bool = False, log=print, _after_copy=None) -> dict:
    """Copy staged files into datasets/<name>/v<n>/, verify them, then write manifest.json last.

    The manifest is the release: until it exists, v<n>/ is not a release, and the next run
    publishes v<n+1> with whatever is not yet in a manifest. Raw captures are never touched.
    """
    results = [r for r in results if r]
    parent = latest_manifest(store, prefix, dataset)
    # A retried publish (for example after its worker was killed once the manifest was already
    # written) must not release the same captures again under a new version.
    released = {e["id"] for e in parent.get("episodes", [])} if parent else set()
    again = [r["id"] for r in results if r["id"] in released]
    if again:
        log("publish: %d capture(s) of this run are already in release v%d; not released again"
            % (len(again), parent["version"]))
        results = [r for r in results if r["id"] not in released]
    if not results:
        log("publish: nothing new to release; the latest release stays v%d" % (parent["version"] if parent else 0))
        return {"published": False, "version": parent["version"] if parent else 0,
                "quarantined": len(checked.get("quarantined", []))}
    n = max(versions(store, prefix, dataset) + [0]) + 1
    base = "%sdatasets/%s/v%d/" % (prefix, dataset, n)
    total = sum(len(r["files"]) for r in results)
    log("publish: copying %d file(s) of %d capture(s) into %s" % (total, len(results), _rel(prefix, base)))
    episodes, done = [], 0
    for r in sorted(results, key=lambda r: r["id"]):
        files = []
        for f in r["files"]:
            dest = "%sepisodes/%s/%s" % (base, r["id"], f["name"])
            store.copy(dest, prefix + f["staging"])
            # The MD5 transform computed from the bytes it uploaded; the staging ETag is not used
            # because it is not an MD5 when the staged object was uploaded multipart.
            check_copy(store, dest, f["size"], f["md5"], prefix)
            files.append({"key": _rel(prefix, dest), "size": f["size"], "sha256": f["sha256"]})
            done += 1
            if _after_copy:
                _after_copy(done)
        episodes.append({"id": r["id"], "release": "v%d" % n, "files": files, "source": r["source"],
                         "stats": r["stats"]})
        log("publish %d/%d: %s" % (done, total, r["id"]))
    carried = parent.get("episodes", []) if parent else []
    manifest = {
        "format": FORMAT, "dataset": dataset, "version": n, "parent": parent["version"] if parent else None,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "run_id": run_id,
        "options": {"video_fps": opts.video_fps, "video_width": opts.video_width, "sample_hz": opts.sample_hz,
                    "topics": list(opts.topics), "min_duration_s": opts.min_duration_s},
        "tools": tools,
        "counts": {"episodes": len(carried) + len(episodes), "new_episodes": len(episodes),
                   "files": sum(len(e["files"]) for e in carried + episodes),
                   "quarantined_this_run": len(checked.get("quarantined", [])),
                   "filtered_this_run": len(checked.get("filtered", []))},
        "episodes": carried + episodes,
        "quarantined": checked.get("quarantined", []),
        "filtered": (parent.get("filtered", []) if parent else []) + checked.get("filtered", []),
    }
    store.put_bytes(base + MANIFEST, json.dumps(manifest, indent=2).encode())
    log("publish: wrote %s last: release v%d has %d episode(s), %d new" % (
        _rel(prefix, base + MANIFEST), n, manifest["counts"]["episodes"], len(episodes)))
    if not keep_staging:
        for r in results:
            for f in r["files"]:
                store.delete(prefix + f["staging"])
        log("publish: removed this run's %d staging file(s)" % total)
    return {"published": True, "version": n, "manifest": _rel(prefix, base + MANIFEST),
            "episodes": manifest["counts"]["episodes"], "new_episodes": len(episodes),
            "quarantined": len(checked.get("quarantined", []))}


def verify_release(store: Store, prefix: str, manifest: dict, *, only_new: bool = False, progress=None) -> dict:
    """Download every file the manifest lists and compare size and SHA-256."""
    files = [f for e in manifest["episodes"] if not only_new or e["release"] == "v%d" % manifest["version"]
             for f in e["files"]]
    bad = []
    with tempfile.TemporaryDirectory(prefix="verify-") as tmp:
        for i, f in enumerate(files, 1):
            if progress:
                progress(i, len(files), f["key"])
            p = store.download(prefix + f["key"], Path(tmp) / "f")
            if p.stat().st_size != f["size"] or sha256_file(p) != f["sha256"]:
                bad.append(f["key"])
    return {"checked": len(files), "mismatched": bad}
