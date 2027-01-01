"""Do the incremental (Delta) and full rebuild (Parquet) Silver tables hold the same rows?"""

import json
import sys
from pathlib import Path

from mednova.pipeline.run import fingerprint
from mednova.pipeline.session import get_spark


def main(incremental_lake: str, full_lake: str) -> int:
    spark = get_spark(delta=True)
    ignore = ("_ingested_at",)  # two lakes ingest at different moments
    ours = fingerprint(spark, Path(incremental_lake) / "silver", "delta", ignore)
    theirs = fingerprint(spark, Path(full_lake) / "silver", ignore=ignore)
    tables = ("claim", "claim_line", "claim_event")
    result = {t: {"rows": ours[t]["rows"], "match": ours[t] == theirs[t]} for t in tables}
    print("COMPARE " + json.dumps(result))
    return 0 if all(r["match"] for r in result.values()) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
