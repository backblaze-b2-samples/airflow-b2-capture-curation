"""The example captures: real drone-racing episodes cut from one pinned public recording.

`build` downloads one flight of the TII-RATM drone racing dataset, as converted to MCAP by
Voxel51 (CC BY 4.0, see THIRD_PARTY_NOTICES.md), checks its SHA-256, and splits the stretch
where its camera records into eight consecutive episodes of equal length. Each episode is an
MCAP log with every channel's messages in its time window and an MP4 of the same window,
re-encoded from the log's H.264 camera stream so that it starts on a keyframe. Two episodes
are damaged on purpose: ep-0005's log fails its CRC check, ep-0006's clip is cut short.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import struct
import tempfile
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer

from .captures import has_encoder, need_tool, run_tool


@dataclass(frozen=True)
class Source:
    url: str
    sha256: str
    size: int
    name: str  # file name in the download cache


REVISION = "cf5751f3693331301d42ea025dfb7d16ed5195ec"
SOURCE = Source(
    url="https://huggingface.co/datasets/Voxel51/TII-RATM-Drone-Racing/resolve/%s/"
        "data/flight-09p-lemniscate/episode.fo.mcap" % REVISION,
    sha256="d8d5ecdee953eb1d57ed4980b3abeaf34fd814a25e91a8374b7626b151c4d790",
    size=86_921_441,
    name="tii-ratm-flight-09p-lemniscate-%s.mcap" % REVISION[:12],
)
VIDEO_TOPIC = "/camera"
# (folder, site, date, episodes): six captures for the first cycle, two for the second.
LAYOUT = (("captures", "site-a", "2026-01-15", 6), ("captures-next", "site-a", "2026-01-16", 2))
CORRUPT, INCOMPLETE = "ep-0005", "ep-0006"
STAMP = ".examples.json"
_USER_AGENT = "b2-capture-curation/0.1.0 (sample; examples download)"


class DownloadError(Exception):
    """The example recording could not be downloaded or did not match its pinned SHA-256."""


@dataclass
class Built:
    files: list[tuple[Path, int]]  # (path, size in bytes)
    skipped: bool  # True when everything was already in place


# ---------------------------------------------------------------- download


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def cached(cache: Path, source: Source = SOURCE) -> bool:
    p = cache / source.name
    return p.is_file() and p.stat().st_size == source.size and _sha256(p) == source.sha256


def fetch(cache: Path, source: Source = SOURCE, progress=None) -> tuple[Path, bool]:
    """The verified recording in `cache`, downloaded unless a matching copy is there.

    Returns (path, downloaded). `progress(done, total)` is called as bytes arrive.
    """
    dest = cache / source.name
    if cached(cache, source):
        return dest, False
    cache.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    h, done = hashlib.sha256(), 0
    req = urllib.request.Request(source.url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=60) as r, open(part, "wb") as out:
            total = int(r.headers.get("Content-Length") or source.size)
            for block in iter(lambda: r.read(1 << 20), b""):
                out.write(block)
                h.update(block)
                done += len(block)
                if progress:
                    progress(done, total)
    except urllib.error.HTTPError as e:
        part.unlink(missing_ok=True)
        raise DownloadError("could not download the example recording: HTTP %d from %s; run "
                            "`b2-capture-curation examples` again later" % (e.code, _host(source.url)))
    except (urllib.error.URLError, OSError) as e:
        part.unlink(missing_ok=True)
        reason = getattr(e, "reason", None)
        raise DownloadError("could not download the example recording from %s (%s); check your network "
                            "and run `b2-capture-curation examples` again"
                            % (_host(source.url), type(reason if isinstance(reason, Exception) else e).__name__))
    if done != source.size or h.hexdigest() != source.sha256:
        part.unlink(missing_ok=True)
        raise DownloadError("the downloaded example recording (%d bytes) does not match its pinned size and "
                            "SHA-256; run `b2-capture-curation examples` again" % done)
    os.replace(part, dest)
    return dest, True


def _host(url: str) -> str:
    return urllib.request.urlparse(url).netloc or "a local file"


# ---------------------------------------------------------------- split


def _varint(b: bytes, i: int) -> tuple[int, int]:
    shift = val = 0
    while True:
        c = b[i]
        i += 1
        val |= (c & 0x7F) << shift
        if not c & 0x80:
            return val, i
        shift += 7


def _pb_fields(b: bytes) -> dict[int, list]:
    """Top-level fields of a protobuf message; length-delimited values stay bytes."""
    i, out = 0, {}
    while i < len(b):
        key, i = _varint(b, i)
        no, wt = key >> 3, key & 7
        if wt == 0:
            v, i = _varint(b, i)
        elif wt == 2:
            n, i = _varint(b, i)
            v, i = b[i:i + n], i + n
        elif wt == 1:
            v, i = b[i:i + 8], i + 8
        elif wt == 5:
            v, i = b[i:i + 4], i + 4
        else:
            raise ValueError("unsupported protobuf wire type %d" % wt)
        out.setdefault(no, []).append(v)
    return out


def video_frames(src: Path, topic: str = VIDEO_TOPIC):
    """(log_time, H.264 Annex-B access unit) for each foxglove.CompressedVideo message of `topic`.

    CompressedVideo carries one frame per message in field 3 (`data`), its codec in field 4.
    """
    with open(src, "rb") as f:
        for _, _, msg in make_reader(f, validate_crcs=True).iter_messages(topics=[topic], log_time_order=True):
            fields = _pb_fields(msg.data)
            fmt = fields.get(4, [b"h264"])[0].decode("utf-8", "replace")
            if fmt != "h264":
                raise ValueError("%s carries %s video; the examples need h264" % (topic, fmt))
            yield msg.log_time, fields[3][0]


def windows(start: int, end: int, n: int) -> list[tuple[int, int]]:
    """n consecutive windows of equal length from start to end (nanoseconds)."""
    step = (end - start) // n
    edges = [start + i * step for i in range(n)] + [end]
    return list(zip(edges[:-1], edges[1:]))


def _episodes() -> list[tuple[str, Path]]:
    out, n = [], 0
    for folder, site, date, count in LAYOUT:
        for _ in range(count):
            n += 1
            out.append(("ep-%04d" % n, Path(folder) / site / date))
    return out


def _write_mcaps(src: Path, paths: list[Path], bounds: list[tuple[int, int]]) -> None:
    """One MCAP per window with every schema and channel of src and the messages in that window.

    Windows are half-open except the last, which includes its end.
    """
    files = [open(p, "wb") for p in paths]
    try:
        with open(src, "rb") as fin:
            reader = make_reader(fin, validate_crcs=True)
            summary = reader.get_summary()
            writers, chans = [], []
            for f in files:
                w = Writer(f, compression=CompressionType.ZSTD)  # chunk CRCs on (the default)
                w.start(profile=reader.get_header().profile, library="airflow-b2-capture-curation examples")
                sids = {s.id: w.register_schema(s.name, s.encoding, s.data) for s in summary.schemas.values()}
                chans.append({c.id: w.register_channel(c.topic, c.message_encoding, sids.get(c.schema_id, 0),
                                                       c.metadata) for c in summary.channels.values()})
                writers.append(w)
            last = len(bounds) - 1
            for _, channel, msg in reader.iter_messages(log_time_order=True):
                for i, (lo, hi) in enumerate(bounds):
                    if lo <= msg.log_time < hi or (i == last and msg.log_time == hi):
                        writers[i].add_message(chans[i][channel.id], log_time=msg.log_time,
                                               publish_time=msg.publish_time, data=msg.data, sequence=msg.sequence)
                        break
            for w in writers:
                w.finish()
    finally:
        for f in files:
            f.close()


def _write_mp4(h264: Path, dst: Path, rate: float, first: int, count: int) -> None:
    """Frames first..first+count-1 of the stream, re-encoded so the clip starts on a keyframe.

    The index ('moov') stays at the end of the file, as a camera recorder writes it.
    """
    codec = ["-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-pix_fmt", "yuv420p"] \
        if has_encoder("libx264") else ["-c:v", "mpeg4", "-q:v", "5"]
    run_tool([need_tool("ffmpeg"), "-hide_banner", "-loglevel", "error", "-y", "-f", "h264",
              "-r", "%.6f" % rate, "-i", str(h264),  # the rate the log measured, not the stream's own
              "-vf", "trim=start_frame=%d:end_frame=%d,setpts=PTS-STARTPTS" % (first, first + count),
              "-an", *codec, str(dst)])


def corrupt_crc(path: Path) -> None:
    """Flip the stored CRC of the log's first chunk: the data still decompresses, the check fails."""
    data = bytearray(path.read_bytes())
    i = 8  # after the magic
    while i + 9 <= len(data):
        op, length = data[i], struct.unpack_from("<Q", data, i + 1)[0]
        if op == 0x06:  # Chunk: start time, end time, uncompressed size (u64 each), then the CRC (u32)
            data[i + 9 + 24] ^= 0xFF
            path.write_bytes(bytes(data))
            return
        i += 9 + length
    raise ValueError("%s has no chunk to corrupt" % path)


def truncate(path: Path) -> None:
    """Keep the first half of the clip: its 'moov' index at the end is gone."""
    data = path.read_bytes()
    path.write_bytes(data[: len(data) // 2])


def split(src: Path, out: Path, say=None) -> list[Path]:
    """Write the eight episodes of `src` under out/<folder>/<site>/<date>/; returns the files."""
    say = say or (lambda msg: None)
    eps = _episodes()
    with tempfile.TemporaryDirectory(prefix="b2-capture-curation-") as tmp:
        h264 = Path(tmp) / "camera.h264"
        times = []
        with open(h264, "wb") as f:
            for t, frame in video_frames(src):
                times.append(t)
                f.write(frame)
        if len(times) < 2 * len(eps):
            raise ValueError("%s has too few %s frames (%d) for %d episodes" % (src, VIDEO_TOPIC, len(times), len(eps)))
        bounds = windows(times[0], times[-1], len(eps))
        rate = (len(times) - 1) / ((times[-1] - times[0]) / 1e9)
        say("Splitting %.1f s of camera time into %d episodes of %.1f s (MCAP log + MP4 clip each)."
            % ((times[-1] - times[0]) / 1e9, len(eps), (bounds[0][1] - bounds[0][0]) / 1e9))
        for _, d in eps:
            (out / d).mkdir(parents=True, exist_ok=True)
        mcaps = [out / d / (ep + ".mcap") for ep, d in eps]
        say("  writing the %d MCAP logs" % len(eps))
        _write_mcaps(src, mcaps, bounds)
        files = []
        for n, ((ep, d), (lo, hi)) in enumerate(zip(eps, bounds), 1):
            first = sum(1 for t in times if t < lo)
            count = sum(1 for t in times if lo <= t < hi or (n == len(eps) and t == hi))
            mp4 = out / d / (ep + ".mp4")
            _write_mp4(h264, mp4, rate, first, count)
            say("  %d of %d: %s (%d frames)" % (n, len(eps), ep, count))
            files += [out / d / (ep + ".mcap"), mp4]
    for ep, d in eps:
        if ep == CORRUPT:
            corrupt_crc(out / d / (ep + ".mcap"))
        if ep == INCOMPLETE:
            truncate(out / d / (ep + ".mp4"))
    return files


# ---------------------------------------------------------------- build


def _expected(out: Path) -> list[Path]:
    return [out / d / (ep + ext) for ep, d in _episodes() for ext in (".mcap", ".mp4")]


def _up_to_date(out: Path, source: Source) -> bool:
    try:
        stamp = json.loads((out / STAMP).read_text())
    except (OSError, ValueError):
        return False
    files = stamp.get("files", {}) if isinstance(stamp, dict) else {}
    if stamp.get("source_sha256") != source.sha256:
        return False
    for p in _expected(out):
        rel = p.relative_to(out).as_posix()
        if rel not in files or not p.is_file() or p.stat().st_size != files[rel]:
            return False
    return True


def build(out: Path, cache: Path, *, source: Source = SOURCE, progress=None, say=None) -> Built:
    """Fetch the recording into `cache` and write the example captures under `out`.

    Does nothing when `out` already holds them (checked against the stamp file it writes).
    Earlier .mcap and .mp4 files in the target folders are replaced.
    """
    say = say or (lambda msg: None)
    if _up_to_date(out, source):
        return Built([(p, p.stat().st_size) for p in _expected(out)], skipped=True)
    if not cached(cache, source):
        say("Downloading the example recording, %.1f MB, from %s into %s (once; later runs reuse it)."
            % (source.size / 1e6, _host(source.url), cache))
    src, _ = fetch(cache, source, progress=progress)
    out.mkdir(parents=True, exist_ok=True)
    tmp = out / ".examples-build"
    shutil.rmtree(tmp, ignore_errors=True)
    try:
        split(src, tmp, say=say)
        for folder, site, date, _ in LAYOUT:
            dest = out / folder / site / date
            dest.mkdir(parents=True, exist_ok=True)
            for old in dest.iterdir():
                if old.is_file() and old.suffix in (".mcap", ".mp4"):
                    old.unlink()
            for f in sorted((tmp / folder / site / date).iterdir()):
                os.replace(f, dest / f.name)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    files = [(p, p.stat().st_size) for p in _expected(out)]
    (out / STAMP).write_text(json.dumps({"source_sha256": source.sha256,
                                         "files": {p.relative_to(out).as_posix(): n for p, n in files}}, indent=1))
    return Built(files, skipped=False)
