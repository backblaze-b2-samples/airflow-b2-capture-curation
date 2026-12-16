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

# Regenerates the committed example captures (synthetic, about 3 MB).
examples:
	rm -rf examples/captures examples/captures-next
	$(CLI) generate examples/captures --episodes 4 --corrupt 1 --incomplete 1 --seconds 3 --date 2026-01-15
	$(CLI) generate examples/captures-next --episodes 2 --corrupt 0 --incomplete 0 --seconds 3 --date 2026-01-16 --start 6

_need-prefix:
	@test -n "$(PREFIX)" || { echo 'Set PREFIX, for example: make cleanup PREFIX="$$B2_SAMPLE_ROOT"' >&2; exit 2; }
