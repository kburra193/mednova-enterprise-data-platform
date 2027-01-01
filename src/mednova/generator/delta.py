"""A small follow-on delivery: new claims, corrections to existing ones and resends.

Everything is recent (service dates in the last two weeks), as a daily feed would be.
"""

from collections import Counter
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from random import Random

from mednova.generator.claims import build_claims, build_events, correct
from mednova.generator.config import GeneratorConfig
from mednova.generator.defects import inject_defects
from mednova.generator.reference import build_reference
from mednova.generator.writers import CsvSink, batch_stream, finish, open_sinks, write_batch
from mednova.money import to_cents

RECENT_DAYS = 14


def generate_delta(config: GeneratorConfig, out: Path, number: int = 1) -> dict:
    if number < 1:
        raise ValueError("delta number starts at 1")
    out = Path(out)
    reference = build_reference(
        Random(f"{config.seed}:reference"), config.patients, config.providers
    )
    sinks = open_sinks(out)
    for name, table in reference.items():
        sinks[f"reference/{name}.csv"] = CsvSink(out / "reference" / f"{name}.csv", list(table[0]))
        sinks[f"reference/{name}.csv"].write(table)
    del reference["patients"]
    recent = config.service_end - timedelta(days=RECENT_DAYS)

    def stream(name: str) -> Random:
        return Random(f"{config.seed}:delta{number}:{name}")

    count = max(100, round(config.claims * 0.01))
    window = replace(config, service_start=recent, claims=count)
    first = config.claims + (number - 1) * count + 1
    new = build_claims(stream("claims"), window, reference, count, first)

    # Rebuild the first base batch (same seeds, so the same claims) to correct and resend.
    base = replace(config, claims=min(config.batch_size, config.claims))
    original = build_claims(batch_stream(config, "claims", 0), base, reference, base.claims, 1)
    delivered_before, defects_before = inject_defects(
        batch_stream(config, "defects", 0), original, base
    )
    damaged = {d["claim_number"] for d in defects_before}
    versions = Counter(c.claim_number for c in original)
    eligible = [
        c
        for c in original
        if c.service_date >= recent
        and c.claim_number not in damaged
        and versions[c.claim_number] == 1
        and c.adjudicated_date
        and c.adjudicated_date < config.as_of
    ]
    picker = stream("pick")
    picker.shuffle(eligible)
    share = max(1, min(count // 5, len(eligible) // 2))
    prices = {p["procedure_code"]: to_cents(p["unit_price"]) for p in reference["procedure_codes"]}
    rng = stream("correct")
    corrections = [x for c in eligible[:share] if (x := correct(rng, c, prices, config.as_of))]
    resends = eligible[share : 2 * share]

    events = build_events(stream("events"), [*new, *corrections], 50_000_000 + number * 1_000_000)
    delivered, defects = inject_defects(stream("defects"), new, window)
    write_batch(sinks, [*delivered, *corrections, *resends], events, defects)
    totals = {
        "new_claims": len(new),
        "corrections": len(corrections),
        "resends": len(resends),
        "events": len(events),
        "injected_defects": len(defects),
        "delivered_claim_records": len(delivered) + len(corrections) + len(resends),
        "service_from": date.isoformat(recent),
    }
    return finish(out, config, sinks, totals)
