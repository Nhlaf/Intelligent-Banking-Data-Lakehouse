import json
from pathlib import Path


def test_all_n8n_workflows_are_valid_and_have_manual_trigger() -> None:
    root = Path("workflows/n8n")
    files = sorted(root.glob("*.json"))
    assert len(files) >= 6
    for path in files:
        workflow = json.loads(path.read_text(encoding="utf-8"))
        assert workflow["name"]
        assert workflow["nodes"]
        node_types = {node["type"] for node in workflow["nodes"]}
        assert "n8n-nodes-base.manualTrigger" in node_types
        assert not any(
            node.get("parameters", {}).get("url", "").startswith("http://host.docker.internal")
            for node in workflow["nodes"]
        )
