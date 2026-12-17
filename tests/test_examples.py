"""`examples`: fetch the pinned recording and split it into episodes, offline.

The real recording (87 MB) is never downloaded here. A small generated MCAP with a
foxglove.CompressedVideo-like H.264 channel stands in for it, and a local file:// URL for the
download.
"""
import hashlib
import json
import subprocess

import pytest
from mcap.reader import make_reader

from capture_curation import captures, cli, examples
from capture_curation.transform import Options

FRAMES, FPS = 40, 10


def _varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _field(no: int, data: bytes) -> bytes:
    return _varint(no << 3 | 2) + _varint(len(data)) + data


def compressed_video(sec: int, nsec: int, frame: bytes) -> bytes:
    """foxglove.CompressedVideo: 1 timestamp, 2 frame_id, 3 data, 4 format."""
    ts = _varint(1 << 3) + _varint(sec) + _varint(2 << 3) + _varint(nsec)
    return _field(1, ts) + _field(2, b"cam") + _field(3, frame) + _field(4, b"h264")


def h264_access_units(tmp_path) -> list[bytes]:
    """FRAMES frames of H.264 Annex-B with access unit delimiters, one access unit per frame.

    The stream's own timing says 25 fps while the log stamps frames at FPS (10), as a real
    recording's stream timing may disagree with its log: the clip must follow the log.
    """
    if not captures.has_encoder("libx264"):
        pytest.skip("needs FFmpeg with libx264 to build a test H.264 stream")
    raw = tmp_path / "cam.h264"
    subprocess.run([captures.need_tool("ffmpeg"), "-hide_banner", "-loglevel", "error", "-y", "-f", "lavfi",
                    "-i", "testsrc2=size=160x120:rate=25", "-frames:v", str(FRAMES), "-c:v", "libx264",
                    "-g", "10", "-bsf:v", "h264_metadata=aud=insert", "-f", "h264", str(raw)], check=True)
    aud = b"\x00\x00\x00\x01\x09"
    parts = raw.read_bytes().split(aud)
    units = [aud + p for p in parts if p]
    assert len(units) == FRAMES
    return units


@pytest.fixture(scope="module")
def recording(tmp_path_factory):
    """An MCAP shaped like the real one: /camera starts after the log does, and other channels."""
    from mcap.writer import CompressionType, Writer

    tmp = tmp_path_factory.mktemp("rec")
    units = h264_access_units(tmp)
    path = tmp / "flight.mcap"
    t0 = 1_000_000_000_000_000_000
    cam_start = t0 + 2_000_000_000  # the camera starts 2 s into the log, like the real flight
    with open(path, "wb") as f:
        w = Writer(f, compression=CompressionType.ZSTD)
        w.start(profile="", library="test")
        video = w.register_schema("foxglove.CompressedVideo", "protobuf", b"")
        js = w.register_schema("Plot", "jsonschema", b"{}")
        cam = w.register_channel("/camera", "protobuf", video)
        imu = w.register_channel("/imu.plot", "json", js)
        pose = w.register_channel("/pose-vio", "json", js)
        once = w.register_channel("/gates", "json", js)
        w.add_message(once, log_time=t0, publish_time=t0, data=b"{}")
        for i in range(70):  # /imu.plot at 10 Hz over 7 s, from the log start
            t = t0 + i * 100_000_000
            w.add_message(imu, log_time=t, publish_time=t, data=json.dumps({"i": i}).encode(), sequence=i)
            w.add_message(pose, log_time=t + 1, publish_time=t + 1, data=b"{}", sequence=i)
        for i, unit in enumerate(units):
            t = cam_start + i * 100_000_000
            w.add_message(cam, log_time=t, publish_time=t, data=compressed_video(t // 10**9, t % 10**9, unit),
                          sequence=i)
        w.finish()
    return {"path": path, "cam_start": cam_start, "cam_end": cam_start + (FRAMES - 1) * 100_000_000}


@pytest.fixture(scope="module")
def split(recording, tmp_path_factory):
    out = tmp_path_factory.mktemp("examples")
    files = examples.split(recording["path"], out)
    return out, files


def ep_paths(out):
    first = out / "captures" / "site-a" / "2026-01-15"
    nxt = out / "captures-next" / "site-a" / "2026-01-16"
    return {**{"ep-%04d" % n: first / ("ep-%04d" % n) for n in range(1, 7)},
            **{"ep-%04d" % n: nxt / ("ep-%04d" % n) for n in (7, 8)}}


def test_video_frames_reads_h264_from_compressed_video(recording):
    frames = list(examples.video_frames(recording["path"], "/camera"))
    assert len(frames) == FRAMES
    assert frames[0][0] == recording["cam_start"] and frames[0][1].startswith(b"\x00\x00\x00\x01\x09")


def test_windows_are_equal_and_cover_the_span():
    w = examples.windows(100, 900, 8)
    assert len(w) == 8 and w[0][0] == 100 and w[-1][1] == 900
    assert all(b - a == 100 for a, b in w)
    assert all(w[i][1] == w[i + 1][0] for i in range(7))


def test_split_layout_six_then_two(split):
    out, files = split
    paths = ep_paths(out)
    assert sorted(p.relative_to(out).as_posix() for p in files) == sorted(
        (paths[ep].with_suffix(ext)).relative_to(out).as_posix() for ep in paths for ext in (".mcap", ".mp4"))


def test_split_episodes_cover_consecutive_camera_windows(recording, split):
    out, _ = split
    paths = ep_paths(out)
    span = recording["cam_end"] - recording["cam_start"]
    bounds = examples.windows(recording["cam_start"], recording["cam_end"], 8)
    for i, ep in enumerate(sorted(paths)):
        if ep == "ep-0005":
            continue
        with open(paths[ep].with_suffix(".mcap"), "rb") as f:
            r = make_reader(f, validate_crcs=True)
            topics = {c.topic for c in r.get_summary().channels.values()}
            times = [m.log_time for _, _, m in r.iter_messages()]
        # Every channel of the source is declared, and every message falls in the episode's window.
        assert topics == {"/camera", "/imu.plot", "/pose-vio", "/gates"}
        lo, hi = bounds[i]
        assert times and all(lo <= t <= hi for t in times)
        assert all(t < hi for t in times) or i == 7
    assert span // 8 == bounds[0][1] - bounds[0][0]


def test_split_good_episodes_validate_and_select_with_defaults(split):
    out, _ = split
    paths = ep_paths(out)
    opts = Options(min_duration_s=0.2)
    for ep in ("ep-0001", "ep-0004", "ep-0007", "ep-0008"):
        mc = captures.check_mcap(paths[ep].with_suffix(".mcap"))
        mp = captures.check_mp4(paths[ep].with_suffix(".mp4"))
        assert mc.ok and mp.ok, (ep, mc, mp)
        assert examples.VIDEO_TOPIC in mc.info["topics"]
        assert mp.info["width"] == 160 and mp.info["duration_s"] == pytest.approx(0.5, abs=0.11)
        assert {t for t in ("/camera", "/imu.plot", "/pose-vio")} <= set(mc.info["topics"])
        assert opts.topics == ("/camera", "/imu.plot", "/pose-vio")


def test_split_marks_ep5_corrupt_by_crc_and_ep6_incomplete(split):
    out, _ = split
    paths = ep_paths(out)
    bad_log = captures.check_mcap(paths["ep-0005"].with_suffix(".mcap"))
    assert not bad_log.ok and bad_log.status == "corrupt" and "CRC" in bad_log.reason
    assert captures.check_mp4(paths["ep-0005"].with_suffix(".mp4")).ok
    bad_clip = captures.check_mp4(paths["ep-0006"].with_suffix(".mp4"))
    assert not bad_clip.ok and bad_clip.status == "incomplete"
    assert captures.check_mcap(paths["ep-0006"].with_suffix(".mcap")).ok


def _source(tmp_path, data: bytes) -> examples.Source:
    src = tmp_path / "remote.bin"
    src.write_bytes(data)
    return examples.Source(url=src.as_uri(), sha256=hashlib.sha256(data).hexdigest(), size=len(data),
                           name="flight.mcap")


def test_fetch_downloads_verifies_and_reuses_the_cache(tmp_path):
    data = b"mcap" * 5000
    source = _source(tmp_path, data)
    seen = []
    path, downloaded = examples.fetch(tmp_path / "cache", source, progress=lambda d, t: seen.append((d, t)))
    assert downloaded and path.read_bytes() == data and seen[-1] == (len(data), len(data))
    path2, downloaded2 = examples.fetch(tmp_path / "cache", source)
    assert path2 == path and not downloaded2


def test_fetch_rejects_a_checksum_mismatch_and_replaces_a_bad_cache(tmp_path):
    data = b"mcap" * 100
    source = _source(tmp_path, data)
    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / source.name).write_bytes(b"stale" * 80)  # same size, other content: downloaded again
    path, downloaded = examples.fetch(cache, source)
    assert downloaded and path.read_bytes() == data
    wrong = examples.Source(url=source.url, sha256="0" * 64, size=source.size, name="other.mcap")
    with pytest.raises(examples.DownloadError, match="SHA-256"):
        examples.fetch(cache, wrong)
    assert not (cache / "other.mcap").exists()


def test_fetch_network_failure_is_a_download_error(tmp_path):
    source = examples.Source(url="http://127.0.0.1:9/flight.mcap", sha256="0" * 64, size=1, name="f.mcap")
    with pytest.raises(examples.DownloadError, match="examples"):
        examples.fetch(tmp_path, source)


def test_build_is_idempotent_and_replaces_previous_files(recording, tmp_path):
    data = recording["path"].read_bytes()
    source = examples.Source(url=recording["path"].as_uri(), sha256=hashlib.sha256(data).hexdigest(),
                             size=len(data), name="flight.mcap")
    out = tmp_path / "examples"
    old = out / "captures" / "site-a" / "2026-01-15"
    old.mkdir(parents=True)
    (old / "ep-0001.mcap").write_bytes(b"synthetic")  # a previous synthetic capture is replaced
    first = examples.build(out, tmp_path / "cache", source=source)
    assert not first.skipped and len(first.files) == 16
    assert (old / "ep-0001.mcap").read_bytes()[:8] == b"\x89MCAP0\r\n"
    mtimes = {p: p.stat().st_mtime_ns for p, _ in first.files}
    again = examples.build(out, tmp_path / "cache", source=source)
    assert again.skipped and [p for p, _ in again.files] == [p for p, _ in first.files]
    assert all(p.stat().st_mtime_ns == m for p, m in mtimes.items())
    assert not list(out.glob(".examples-build*"))


def test_cli_examples_download_failure_exits_3(monkeypatch, tmp_path, capsys):
    def fail(*a, **k):
        raise examples.DownloadError("could not download the example recording (URLError)")

    monkeypatch.setattr(examples, "build", fail)
    assert cli.main(["examples", str(tmp_path / "ex")]) == 3
    assert "could not download" in capsys.readouterr().err


def test_cli_examples_lists_files_and_sizes(monkeypatch, tmp_path, capsys):
    f = tmp_path / "ex" / "captures" / "site-a" / "2026-01-15" / "ep-0001.mcap"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"x" * 2048)
    monkeypatch.setattr(examples, "build", lambda out, cache, **k: examples.Built([(f, 2048)], skipped=False))
    assert cli.main(["examples", str(tmp_path / "ex")]) == 0
    out = capsys.readouterr().out
    assert "ep-0001.mcap" in out and "2.0 KB" in out and "1 file" in out
