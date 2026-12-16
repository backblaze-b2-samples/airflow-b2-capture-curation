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

The captures in `examples/` and those the `generate` command writes are synthetic and
produced by this sample (see `ASSETS.md`). No third-party dataset or model is used.
