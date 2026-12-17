"""Generator, validation and the FFmpeg + MCAP transform, on local files."""
import pytest

from capture_curation import captures
from capture_curation.transform import Options, downsample_mcap, select, transcode_video


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    out = tmp_path_factory.mktemp("captures")
    made = captures.generate(out, episodes=2, corrupt=1, incomplete=1, seconds=3, date="2026-01-15")
    return {g.kind if g.kind != "good" else g.episode: g for g in made}


def test_generator_layout(generated):
    g = generated["ep-0001"]
    assert [f.name for f in g.files] == ["ep-0001.mcap", "ep-0001.mp4"]
    assert g.files[0].parent.parts[-2:] == ("site-a", "2026-01-15")


def test_good_capture_validates(generated):
    m, v = generated["ep-0001"].files
    mc, mp = captures.check_mcap(m), captures.check_mp4(v)
    assert mc.ok and mc.info["duration_s"] >= 2.9 and set(mc.info["topics"]) == set(captures.TOPICS)
    assert mp.ok and mp.info["width"] == 640 and mp.info["duration_s"] == pytest.approx(3, abs=0.2)


def test_corrupt_log_is_corrupt(generated):
    c = captures.check_mcap(generated["corrupt"].files[0])
    assert not c.ok and c.status == "corrupt"


def test_truncated_clip_is_incomplete(generated):
    c = captures.check_mp4(generated["incomplete"].files[1])
    assert not c.ok and c.status == "incomplete"


def test_truncated_log_is_incomplete(generated, tmp_path):
    src = generated["ep-0001"].files[0].read_bytes()
    cut = tmp_path / "cut.mcap"
    cut.write_bytes(src[: len(src) * 2 // 3])
    c = captures.check_mcap(cut)
    assert not c.ok and c.status == "incomplete"


def test_garbage_is_corrupt(tmp_path):
    junk = tmp_path / "junk.mp4"
    junk.write_bytes(b"not a video" * 100)
    assert captures.check_mp4(junk).status == "corrupt"
    junk_log = tmp_path / "junk.mcap"
    junk_log.write_bytes(b"not a log" * 100)
    assert captures.check_mcap(junk_log).status == "corrupt"


def test_transform_downsamples_and_reencodes(generated, tmp_path):
    m, v = generated["ep-0002"].files
    opts = Options(video_fps=5, video_width=160, sample_hz=10, topics=("/imu.plot", "/pose-vio"))
    stats = downsample_mcap(m, tmp_path / "log.mcap", opts)
    assert set(stats["topics"]) == {"/imu.plot", "/pose-vio"}
    assert stats["topics"]["/imu.plot"] <= 31  # 100 Hz over 3 s -> at most 10 Hz
    out = captures.check_mcap(tmp_path / "log.mcap")
    assert out.ok and set(out.info["topics"]) == {"/imu.plot", "/pose-vio"}
    transcode_video(v, tmp_path / "camera.mp4", opts)
    clip = captures.check_mp4(tmp_path / "camera.mp4")
    assert clip.ok and clip.info["width"] == 160


def test_default_topics_are_the_example_recording_channels():
    assert Options().topics == ("/camera", "/imu.plot", "/pose-vio")


def test_generated_captures_have_the_default_topics(generated):
    info = captures.check_mcap(generated["ep-0001"].files[0]).info
    assert select(info, Options()) == ""


def test_filters():
    info = {"topics": {"/camera": 10, "/imu.plot": 5, "/pose-vio": 3}, "duration_s": 3.0}
    assert select(info, Options()) == ""
    assert "shorter" in select(dict(info, duration_s=1.0), Options())
    assert "missing topics" in select({"topics": {"/imu.plot": 1}, "duration_s": 5}, Options())


def test_options_validate_params():
    assert Options.from_params({"topics": "/imu.plot, /pose-vio"}).topics == ("/imu.plot", "/pose-vio")
    with pytest.raises(ValueError):
        Options.from_params({"video_width": 321})
