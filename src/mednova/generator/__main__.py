import argparse
from dataclasses import replace
from pathlib import Path

from mednova.generator import generate, load_config
from mednova.generator.config import SCALES, scaled


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m mednova.generator", description="Generate synthetic claims source files."
    )
    parser.add_argument("--config", type=Path, default=Path("config/generator.toml"))
    parser.add_argument("--out", type=Path, default=Path("data/raw"))
    parser.add_argument("--claims", type=int)
    parser.add_argument("--scale", type=int, help=f"multiply the 1x workload, e.g. {SCALES}")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--defect-rate", action="append", default=[], metavar="NAME=RATE")
    parser.add_argument("--no-defects", action="store_true", help="produce clean data")
    args = parser.parse_args()

    try:
        config = load_config(args.config, claims=args.claims, seed=args.seed)
        if args.scale:
            config = scaled(config, args.scale)
        rates = {} if args.no_defects else dict(config.defect_rates)
        for item in args.defect_rate:
            name, _, value = item.partition("=")
            rates[name] = float(value)
        summary = generate(replace(config, defect_rates=rates), args.out)
    except (ValueError, OSError) as error:
        parser.error(str(error))

    for name in (
        "unique_claims",
        "claim_versions",
        "delivered_claim_records",
        "events",
        "injected_defects",
    ):
        print(f"{name:>24}: {summary[name]:,}")
    print(f"written to {args.out}")


if __name__ == "__main__":
    main()
