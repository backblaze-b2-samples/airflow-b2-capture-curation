"""compose.yaml offers what docs/commands.md runs inside the container."""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


def test_compose_mounts_examples_read_only_and_keeps_state_in_a_volume():
    svc = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]["airflow"]
    assert "./examples:/work/examples:ro" in svc["volumes"]
    assert "curation-state:/work/.local" in svc["volumes"]
    assert svc["ports"] == ["127.0.0.1:8080:8080"]


def test_compose_docs_unpause_before_trigger():
    doc = (ROOT / "docs" / "commands.md").read_text()
    section = doc[doc.index("## Docker Compose"):]
    assert "upload examples/captures" in section
    # The examples are fetched on the host before Compose mounts them read-only.
    assert section.index("b2-capture-curation examples") < section.index("docker compose up")
    assert section.index("dags unpause capture_curation") < section.index("dags trigger capture_curation")
    assert section.index("b2-capture-curation cleanup") < section.index("docker compose down -v")
