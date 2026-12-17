"""Synthetic robot captures (MCAP log + MP4 camera video) for load tests, and their validation.

A capture, or episode, is a pair of files that share a name under raw/<site>/<date>/:
`<episode>.mcap` (robot log) and `<episode>.mp4` (camera video).
"""
from __future__ import annotations

import json
import math
import random
import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from mcap.exceptions import EndOfFile, McapError
from mcap.records import Channel, Footer, Message
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, Writer

EXTENSIONS = (".mcap", ".mp4")
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Topics the generator writes, with their rates in Hz. The first three carry the names of the
# example recording's channels (the default `topics`), with JSON stand-in payloads.
TOPICS = {"/imu.plot": 100, "/pose-vio": 50, "/camera": 30, "/diagnostics": 1}
_SCHEMA = json.dumps({"type": "object"}).encode()


class ToolMissing(Exception):
    """ffmpeg or ffprobe is not installed."""


def need_tool(name: str) -> str:
    path = shutil.which(name)
    if not path:
        raise ToolMissing("%s not found on PATH: install FFmpeg (for example `brew install ffmpeg` "
                          "or `apt-get install ffmpeg`)" % name)
    return path


def valid_name(part: str) -> bool:
    return bool(_NAME.match(part or ""))


def valid_date(part: str) -> bool:
    return bool(_DATE.match(part or ""))


# ---------------------------------------------------------------- generator


@dataclass
class Generated:
    episode: str
    files: list[Path]
    kind: str  # "good", "corrupt" or "incomplete"


def write_mcap(path: Path, seconds: float, seed: int, start_ns: int = 1_700_000_000_000_000_000) -> None:
    """A JSON-encoded MCAP log with IMU, pose, frame index and diagnostics topics."""
    rng = random.Random(seed)
    with open(path, "wb") as f:
        w = Writer(f, compression=CompressionType.ZSTD)
        w.start(profile="", library="airflow-b2-capture-curation synthetic generator")
        schema = w.register_schema("json", "jsonschema", _SCHEMA)
        chans = {t: w.register_channel(t, "json", schema) for t in TOPICS}
        events = []
        for topic, hz in TOPICS.items():
            n = int(seconds * hz)
            events += [(int(start_ns + i * 1e9 / hz), topic, i) for i in range(n)]
        events.sort()
        x = y = yaw = 0.0
        for t, topic, i in events:
            if topic == "/imu.plot":
                msg = {"ax": rng.gauss(0, 0.1), "ay": rng.gauss(0, 0.1), "az": 9.81 + rng.gauss(0, 0.05),
                       "gz": rng.gauss(0, 0.02)}
            elif topic == "/pose-vio":
                yaw += rng.gauss(0, 0.01)
                x += 0.02 * math.cos(yaw)
                y += 0.02 * math.sin(yaw)
                msg = {"x": round(x, 4), "y": round(y, 4), "yaw": round(yaw, 4)}
            elif topic == "/camera":
                msg = {"frame": i}
            else:
                msg = {"battery": round(1.0 - i * 0.001, 3), "ok": True}
            w.add_message(chans[topic], log_time=t, publish_time=t, data=json.dumps(msg).encode(), sequence=i)
        w.finish()


def write_mp4(path: Path, seconds: float, seed: int, size: str = "640x360", fps: int = 30) -> None:
    """A synthetic camera clip (FFmpeg test pattern), H.264 when available, else MPEG-4 Part 2."""
    ffmpeg = need_tool("ffmpeg")
    pattern = ("testsrc2", "smptehdbars", "rgbtestsrc", "mandelbrot")[seed % 4]
    codec = ["-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p"] \
        if has_encoder("libx264") else ["-c:v", "mpeg4", "-q:v", "5"]
    cmd = [ffmpeg, "-hide_banner", "-loglevel", "error", "-y", "-f", "lavfi",
           "-i", "%s=size=%s:rate=%d" % (pattern, size, fps), "-t", "%.3f" % seconds, *codec, str(path)]
    run_tool(cmd)


_ENCODERS: dict[str, bool] = {}


def has_encoder(name: str) -> bool:
    if name not in _ENCODERS:
        out = subprocess.run([need_tool("ffmpeg"), "-hide_banner", "-encoders"], capture_output=True,
                             text=True, timeout=60).stdout
        _ENCODERS[name] = bool(re.search(r"\s%s\s" % re.escape(name), out))
    return _ENCODERS[name]


def run_tool(cmd: list[str], timeout: int = 600) -> str:
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode:
        tail = (r.stderr or r.stdout).strip().splitlines()[-3:]
        raise RuntimeError("%s failed (exit %d): %s" % (Path(cmd[0]).name, r.returncode, " | ".join(tail)))
    return r.stdout


def generate(out: Path, *, episodes: int = 4, corrupt: int = 1, incomplete: int = 1, seconds: float = 4.0,
             site: str = "site-a", date: str = "2026-01-15", seed: int = 7, start: int = 0,
             progress=None) -> list[Generated]:
    """Write `episodes` good captures plus `corrupt` and `incomplete` bad ones under out/<site>/<date>/.

    A corrupt capture has a garbled MCAP log; an incomplete one has a camera clip cut short
    (no index at the end, as when an upload or recorder stops early).
    """
    if not (valid_name(site) and valid_date(date)):
        raise ValueError("site must be letters, digits, '.', '_' or '-', and date YYYY-MM-DD")
    d = out / site / date
    d.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    plan = ["good"] * episodes + ["corrupt"] * corrupt + ["incomplete"] * incomplete
    made = []
    for n, kind in enumerate(plan, 1):
        ep = "ep-%04d" % (start + n)
        if progress:
            progress(n, len(plan), ep, kind)
        mcap_path, mp4_path = d / (ep + ".mcap"), d / (ep + ".mp4")
        write_mcap(mcap_path, seconds, seed + start + n)
        write_mp4(mp4_path, seconds, seed + start + n)
        if kind == "corrupt":
            data = bytearray(mcap_path.read_bytes())
            for i in range(64, len(data), 97):  # scramble the data section, keep the size
                data[i] = rng.randrange(256)
            mcap_path.write_bytes(bytes(data))
        elif kind == "incomplete":
            data = mp4_path.read_bytes()
            mp4_path.write_bytes(data[: len(data) // 2])
        made.append(Generated(ep, [mcap_path, mp4_path], kind))
    return made


# ---------------------------------------------------------------- validation


@dataclass
class Check:
    ok: bool
    status: str  # "ok", "corrupt" or "incomplete"
    reason: str = ""
    info: dict = field(default_factory=dict)


def check_mcap(path: Path) -> Check:
    """Read every record with CRC checks. A missing footer means the log was cut short."""
    topics: dict[str, int] = {}
    chan_topic: dict[int, str] = {}
    first = last = None
    footer = False
    try:
        with open(path, "rb") as f:
            for rec in StreamReader(f, validate_crcs=True).records:
                if isinstance(rec, Channel):
                    chan_topic[rec.id] = rec.topic
                elif isinstance(rec, Message):
                    t = chan_topic.get(rec.channel_id, "?")
                    topics[t] = topics.get(t, 0) + 1
                    first = rec.log_time if first is None else min(first, rec.log_time)
                    last = rec.log_time if last is None else max(last, rec.log_time)
                elif isinstance(rec, Footer):
                    footer = True
    except EndOfFile:
        return Check(False, "incomplete", "MCAP log ends before its footer (truncated)")
    except McapError as e:
        return Check(False, "corrupt", "MCAP log is not readable: %s" % type(e).__name__)
    except Exception as e:  # malformed records surface as struct or decode errors
        return Check(False, "corrupt", "MCAP log is not readable: %s" % type(e).__name__)
    if not footer:
        return Check(False, "incomplete", "MCAP log has no footer (truncated)")
    if not topics:
        return Check(False, "corrupt", "MCAP log has no messages")
    duration = (last - first) / 1e9 if first is not None else 0.0
    return Check(True, "ok", info={"topics": topics, "messages": sum(topics.values()),
                                   "duration_s": round(duration, 3)})


def check_mp4(path: Path) -> Check:
    """Probe the clip with ffprobe; a missing 'moov' index means the file was cut short."""
    ffprobe = need_tool("ffprobe")
    r = subprocess.run([ffprobe, "-v", "error", "-select_streams", "v:0", "-show_entries",
                        "stream=codec_name,width,height,avg_frame_rate:format=duration",
                        "-of", "json", str(path)], capture_output=True, text=True, timeout=120)
    err = (r.stderr or "").strip()
    with open(path, "rb") as f:
        is_mp4 = f.read(8)[4:8] == b"ftyp"  # a real MP4 starts with its ftyp box
    if r.returncode or not r.stdout.strip():
        if is_mp4 and "moov atom not found" in err:
            return Check(False, "incomplete", "MP4 has no 'moov' index (truncated)")
        return Check(False, "corrupt", "MP4 is not readable by ffprobe")
    try:
        meta = json.loads(r.stdout)
        stream = meta["streams"][0]
        duration = float(meta["format"]["duration"])
    except (ValueError, KeyError, IndexError):
        return Check(False, "corrupt", "MP4 has no video stream")
    if "moov atom not found" in err:
        return Check(False, "incomplete", "MP4 has no 'moov' index (truncated)")
    return Check(True, "ok", info={"codec": stream.get("codec_name"), "width": stream.get("width"),
                                   "height": stream.get("height"), "duration_s": round(duration, 3)})
