#!/bin/sh
# Writes the example captures into this folder with the installed command (see
# docs/walkthrough.md): downloads the 87 MB recording once, then does nothing on later runs.
set -eu
exec b2-capture-curation examples "$(dirname "$0")"
