"""Turn one validated capture into its curated form with FFmpeg and the MCAP library."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer

from .captures import has_encoder, need_tool, run_tool


@dataclass(frozen=True)
class Options:
    """Curation settings; each one is a DAG param (see dags/capture_curation.py)."""
    video_fps: int = 10
    video_width: int = 320
    sample_hz: float = 10.0
    topics: tuple[str, ...] = ("/camera", "/imu.plot", "/pose-vio")  # the examples' channels
    min_duration_s: float = 2.0

    @classmethod
    def from_params(cls, p: dict) -> "Options":
        topics = p.get("topics", cls.topics)
        if isinstance(topics, str):
            topics = [t.strip() for t in topics.split(",") if t.strip()]
        o = cls(int(p.get("video_fps", cls.video_fps)), int(p.get("video_width", cls.video_width)),
                float(p.get("sample_hz", cls.sample_hz)), tuple(topics),
                float(p.get("min_duration_s", cls.min_duration_s)))
        if o.video_fps <= 0 or o.video_width < 16 or o.video_width % 2 or o.sample_hz <= 0 or not o.topics:
            raise ValueError("video_fps and sample_hz must be positive, video_width even and >= 16, "
                             "and topics non-empty")
        return o


def sha256_file(path: Path) -> str:
    return file_digests(path)[0]


def file_digests(path: Path) -> tuple[str, str]:
    """SHA-256 and MD5 of a file in one read. The MD5 is what a single-part S3 ETag holds."""
    sha, md5 = hashlib.sha256(), hashlib.md5(usedforsecurity=False)
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            sha.update(block)
            md5.update(block)
    return sha.hexdigest(), md5.hexdigest()


def select(mcap_info: dict, opts: Options) -> str:
    """Why an otherwise valid capture is left out of the release ('' when it is kept)."""
    missing = [t for t in opts.topics if t not in mcap_info.get("topics", {})]
    if missing:
        return "missing topics: " + ", ".join(missing)
    if mcap_info.get("duration_s", 0) < opts.min_duration_s:
        return "shorter than %.1f s" % opts.min_duration_s
    return ""


def transcode_video(src: Path, dst: Path, opts: Options) -> None:
    """Re-encode to a fixed frame rate and width, without audio, with the index at the front."""
    codec = ["-c:v", "libx264", "-preset", "veryfast", "-crf", "28", "-pix_fmt", "yuv420p"] \
        if has_encoder("libx264") else ["-c:v", "mpeg4", "-q:v", "6"]
    run_tool([need_tool("ffmpeg"), "-hide_banner", "-loglevel", "error", "-y", "-i", str(src),
              "-vf", "fps=%d,scale=%d:-2" % (opts.video_fps, opts.video_width), "-an", *codec,
              "-movflags", "+faststart", str(dst)])


def downsample_mcap(src: Path, dst: Path, opts: Options) -> dict:
    """Keep the selected topics, at most `sample_hz` messages per second per topic."""
    period = int(1e9 / opts.sample_hz)
    kept: dict[str, int] = {}
    last: dict[str, int] = {}
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        reader = make_reader(fin)
        w = Writer(fout, compression=CompressionType.ZSTD)
        w.start(profile=reader.get_header().profile, library="airflow-b2-capture-curation")
        schemas: dict[int, int] = {}
        chans: dict[int, int] = {}
        for schema, channel, msg in reader.iter_messages(topics=list(opts.topics), log_time_order=True):
            t = channel.topic
            if t in last and msg.log_time - last[t] < period:
                continue
            last[t] = msg.log_time
            if channel.id not in chans:
                sid = 0
                if schema is not None:
                    if schema.id not in schemas:
                        schemas[schema.id] = w.register_schema(schema.name, schema.encoding, schema.data)
                    sid = schemas[schema.id]
                chans[channel.id] = w.register_channel(t, channel.message_encoding, sid, channel.metadata)
            w.add_message(chans[channel.id], log_time=msg.log_time, publish_time=msg.publish_time,
                          data=msg.data, sequence=msg.sequence)
            kept[t] = kept.get(t, 0) + 1
        w.finish()
    return {"topics": kept, "messages": sum(kept.values())}
