# Commands read B2_* settings from the environment or ./.env. PREFIX is your root prefix
# (B2_SAMPLE_ROOT in docs/setup-b2.md).
CLI := uv run --frozen b2-capture-curation

.PHONY: setup install unit test demo ui cleanup examples _need-prefix

setup:
	uv sync --frozen

install:
	uv tool install --editable .

# Offline tests: no B2 credentials needed.
unit:
	uv run --frozen pytest -q -m "not b2"

# Offline tests, then the end-to-end test against real B2 when credentials are set: it
# starts Airflow, runs the DAG three times and deletes what it wrote (a few minutes).
test:
	@echo "Running offline tests, then the real-B2 end-to-end test if B2 credentials are set (a few minutes)." >&2
	uv run --frozen pytest -q

demo:
	$(CLI) demo $(if $(PREFIX),--prefix "$(PREFIX)")

ui: _need-prefix
	$(CLI) airflow --prefix "$(PREFIX)" standalone

cleanup: _need-prefix
	$(CLI) cleanup --prefix "$(PREFIX)"

# Downloads the example recording (87 MB, once) and writes the eight example captures to
# examples/captures/ and examples/captures-next/ (gitignored).
examples:
	$(CLI) examples examples

_need-prefix:
	@test -n "$(PREFIX)" || { echo 'Set PREFIX, for example: make cleanup PREFIX="$$B2_SAMPLE_ROOT"' >&2; exit 2; }
