"""CI: compare freshly exported dashboard files with the committed ones and publish them
as notices, so they can be retrieved without credentials."""

import base64
import gzip
import json
import sys
from pathlib import Path

from mednova import dashboard


def main(fresh: str) -> int:
    status = 0
    for name in ("business_metrics", "data_quality"):
        document = json.loads((Path(fresh) / f"{name}.json").read_text(encoding="utf-8"))
        dashboard.validate(name, document)
        # Notices are cut off at 4,096 characters, so send compressed pieces.
        compact = json.dumps(document, separators=(",", ":")).encode()
        text = base64.b64encode(gzip.compress(compact, mtime=0)).decode()
        for part, start in enumerate(range(0, len(text), 4000)):
            print(f"::notice title=Export {name} {part}::{text[start : start + 4000]}")
        committed = dashboard.DATA / f"{name}.json"
        if committed.exists() and json.loads(committed.read_text(encoding="utf-8")) != document:
            print(f"::error title=Stale dashboard data::{committed} differs from a fresh export")
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
