"""Inject known data quality problems and record exactly which claims were damaged."""

from dataclasses import replace
from datetime import timedelta
from random import Random

from mednova.generator.claims import Claim
from mednova.generator.config import DEFECT_TYPES, GeneratorConfig


def _damage(defect: str, claim: Claim, rng: Random) -> list[Claim]:
    """Return the record or records to deliver in place of one clean claim."""
    match defect:
        case "missing_patient_id":
            return [replace(claim, patient_id="")]
        case "exact_duplicate":
            return [claim, claim]
        case "conflicting_duplicate":
            other = "SYN-DX-001" if claim.diagnosis_code != "SYN-DX-001" else "SYN-DX-002"
            return [claim, replace(claim, diagnosis_code=other)]
        case "negative_charge":
            first = replace(claim.lines[0], charge=-claim.lines[0].charge)
            lines = (first, *claim.lines[1:])
            return [replace(claim, lines=lines, total_charge=sum(x.charge for x in lines))]
        case "unknown_procedure":
            first = replace(claim.lines[0], procedure_code="SYN-PR-999")
            return [replace(claim, lines=(first, *claim.lines[1:]))]
        case "total_mismatch":
            return [replace(claim, total_charge=claim.total_charge + 10_000)]
        case "date_order":
            early = claim.service_date - timedelta(days=rng.randint(1, 5))
            return [replace(claim, submitted_date=early)]
        case "unknown_payer":
            return [replace(claim, payer_id="SYN-PAY-99")]
        case "paid_exceeds_allowed":
            return [replace(claim, paid_amount=claim.allowed_amount + 5_000)]
    raise ValueError(f"unknown defect type: {defect}")


def inject_defects(
    rng: Random, claims: list[Claim], config: GeneratorConfig
) -> tuple[list[Claim], list[dict]]:
    """Return the delivered records plus a manifest of every injected defect."""
    adjusted = {c.claim_number for c in claims if c.claim_version > 1}
    candidates = [c for c in claims if c.claim_number not in adjusted]
    rng.shuffle(candidates)

    chosen: dict[tuple, str] = {}
    # paid_exceeds_allowed goes first because only PAID claims qualify.
    for defect in sorted(DEFECT_TYPES, key=lambda d: d != "paid_exceeds_allowed"):
        wanted = round(config.claims * config.defect_rates.get(defect, 0))
        pool = [
            c
            for c in candidates
            if c.key not in chosen and (defect != "paid_exceeds_allowed" or c.status == "PAID")
        ]
        if wanted > len(pool):
            raise ValueError(f"not enough eligible claims for defect {defect}")
        chosen.update({c.key: defect for c in pool[:wanted]})

    delivered: list[Claim] = []
    manifest: list[dict] = []
    for claim in claims:
        defect = chosen.get(claim.key)
        if defect is None:
            delivered.append(claim)
            continue
        delivered.extend(_damage(defect, claim, rng))
        manifest.append(
            {
                "defect_type": defect,
                "rule_id": DEFECT_TYPES[defect],
                "facility_code": claim.facility_code,
                "claim_number": claim.claim_number,
                "claim_version": claim.claim_version,
            }
        )
    return delivered, manifest
