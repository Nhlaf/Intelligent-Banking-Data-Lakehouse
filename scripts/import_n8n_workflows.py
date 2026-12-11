from __future__ import annotations

import json
import subprocess
from pathlib import Path


CANONICAL_NAMES = {
    "Daily KPI Report",
    "Quality Alert",
    "Pipeline Failure Alert",
    "AI Financial Summary",
    "Report Approval",
    "Unusual Transaction Alert",
}


def n8n(*args: str) -> str:
    return subprocess.run(
        ["docker", "exec", "banking-n8n", "n8n", *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def imported_workflows() -> list[dict]:
    n8n("export:workflow", "--all", "--output=/tmp/n8n-export.json")
    subprocess.run(
        ["docker", "cp", "banking-n8n:/tmp/n8n-export.json", "/tmp/n8n-export.json"],
        check=True,
    )
    return json.loads(Path("/tmp/n8n-export.json").read_text(encoding="utf-8"))


def main() -> dict:
    existing = imported_workflows()
    existing_names = {workflow["name"] for workflow in existing}
    canonical_missing = CANONICAL_NAMES - existing_names

    imported = []
    for path in sorted(Path("workflows/n8n").glob("*.json")):
        workflow = json.loads(path.read_text(encoding="utf-8"))
        name = workflow["name"]
        if name not in canonical_missing:
            continue
        n8n("import:workflow", f"--input=/workflows/{path.name}")
        imported.append(name)
    return {"existing": sorted(existing_names), "imported": imported}


if __name__ == "__main__":
    print(json.dumps(main(), indent=2))
