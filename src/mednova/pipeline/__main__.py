import argparse
import json
import logging
from pathlib import Path

from mednova.pipeline.run import run_pipeline
from mednova.pipeline.session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m mednova.pipeline", description="Run Bronze and Silver."
    )
    parser.add_argument("--input", type=Path, default=Path("data/raw"))
    parser.add_argument("--lake", type=Path, default=Path("lake"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    result = run_pipeline(get_spark(), args.input, args.lake)
    print(json.dumps({k: result[k] for k in ("bronze", "counts", "amounts", "seconds")}, indent=2))


if __name__ == "__main__":
    main()
