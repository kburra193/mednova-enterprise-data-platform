"""CI: compare freshly exported dashboard files with the committed ones and publish them
as notices, so they can be retrieved without credentials."""

import json
import sys
from pathlib import Path

from mednova import dashboard


def main(fresh: str) -> int:
    status = 0
    for name in ("business_metrics", "data_quality"):
        document = json.loads((Path(fresh) / f"{name}.json").read_text(encoding="utf-8"))
        dashboard.validate(name, document)
        print(f"::notice title=Export {name}::{json.dumps(document, separators=(',', ':'))}")
        committed = dashboard.DATA / f"{name}.json"
        if committed.exists() and json.loads(committed.read_text(encoding="utf-8")) != document:
            print(f"::error title=Stale dashboard data::{committed} differs from a fresh export")
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
