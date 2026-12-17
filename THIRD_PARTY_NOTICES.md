# Third-party notices

This sample's own code is MIT licensed (see `LICENSE`). It depends on the projects below,
installed from PyPI at the versions pinned in `uv.lock` (or by the Docker image), not copied
into this repository.

| Component | Version | License | Source |
|---|---|---|---|
| Apache Airflow (`apache-airflow`, `apache-airflow-core`; `apache-airflow-task-sdk` 1.4.1) | 3.4.1 | Apache-2.0 | https://github.com/apache/airflow |
| Airflow Amazon provider (`apache-airflow-providers-amazon`) | 9.42.0 | Apache-2.0 | https://github.com/apache/airflow/tree/main/providers/amazon |
| boto3 (botocore 1.43.127) | 1.43.117 | Apache-2.0 | https://github.com/boto/boto3 |
| MCAP Python library (`mcap`) | 1.7.0 | MIT | https://github.com/foxglove/mcap |
| zstandard (MCAP compression) | 0.26.0 | BSD-3-Clause | https://github.com/indygreg/python-zstandard |
| lz4 (MCAP compression) | 4.4.5 | BSD-3-Clause | https://github.com/python-lz4/python-lz4 |
| pytest (tests only) | 9.2.0 | MIT | https://github.com/pytest-dev/pytest |

Other packages Airflow pulls in are listed with their versions in `uv.lock`; each carries its
own license in its distribution.

## FFmpeg (LGPL or GPL)

The sample runs the `ffmpeg` and `ffprobe` programs installed on your machine; it does not
ship or link FFmpeg. FFmpeg is licensed under the LGPL 2.1 or later, and builds that include
GPL components such as libx264 (Homebrew's and Debian's packages do) are licensed under the GPL
2 or later. See https://ffmpeg.org/legal.html. The `Dockerfile` installs Debian's `ffmpeg`
package into the image it builds, so an image you build and distribute carries that package's
GPL terms. Without libx264, the sample encodes MPEG-4 Part 2 with FFmpeg's built-in encoder.

## Base images (Docker only)

- `python:3.12-slim-bookworm` (Docker Official Image; Python under the PSF License, Debian
  packages under their own licenses): https://hub.docker.com/_/python
- `ghcr.io/astral-sh/uv` (uv, MIT or Apache-2.0): https://github.com/astral-sh/uv

## Data

The example captures are not in this repository. `b2-capture-curation examples` downloads one
flight, `data/flight-09p-lemniscate/episode.fo.mcap` at revision
`cf5751f3693331301d42ea025dfb7d16ed5195ec`, of the dataset
[Voxel51/TII-RATM-Drone-Racing](https://huggingface.co/datasets/Voxel51/TII-RATM-Drone-Racing)
on Hugging Face, licensed under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/):

- Source: the [TII-RATM](https://github.com/tii-racing/tii-ratm-dataset) drone racing
  dataset, as published with OpenVINS odometry in
  [alvgaona/tii-ratm-rosbag2](https://huggingface.co/datasets/alvgaona/tii-ratm-rosbag2),
  CC BY 4.0.
- Conversion to MCAP: Voxel51, CC BY 4.0. Its dataset card lists its changes (MCAP format,
  H.264 video, odometry aligned to the motion capture frame).
- Changes made by this sample's `examples` command: the stretch of the flight in which the
  camera records is cut into eight consecutive episodes of equal length; each episode's camera
  stream is re-encoded to an MP4 clip with FFmpeg; the copy of episode `ep-0005`'s log has one
  byte of a stored CRC altered and the copy of `ep-0006`'s clip is cut in half, to exercise the
  quarantine.

The captures that the `generate` command writes for load tests are synthetic and produced by
this sample (FFmpeg test patterns and generated JSON logs).
