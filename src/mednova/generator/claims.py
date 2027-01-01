"""Clean claims: the "truth" before any defect is injected."""

from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from random import Random

from mednova.generator.config import GeneratorConfig
from mednova.generator.reference import FACILITIES, FacilityIds
from mednova.money import to_cents


@dataclass(frozen=True)
class Line:
    line_number: int
    procedure_code: str
    units: int
    charge: int  # cents


@dataclass(frozen=True)
class Claim:
    facility_code: str
    claim_number: str
    claim_version: int
    patient_id: str
    payer_id: str
    provider_id: str
    diagnosis_code: str
    service_date: date
    submitted_date: date
    adjudicated_date: date | None
    status: str  # PENDING, PAID or DENIED
    total_charge: int
    allowed_amount: int | None
    paid_amount: int | None
    denial_reason_code: str
    lines: tuple[Line, ...]

    @property
    def key(self) -> tuple[str, str, int]:
        return self.facility_code, self.claim_number, self.claim_version


def _adjudicate(rng: Random, submitted: date, total: int, facility: str, as_of: date) -> dict:
    decided = submitted + timedelta(days=rng.randint(3, 30))
    denial_rate = 0.08 + 0.015 * int(facility[-1])  # facilities differ, so charts are not flat
    denied = rng.random() < denial_rate
    reason = f"SYN-DR-{rng.randint(1, 6):02d}"
    allowed = total * rng.randint(45, 85) // 100
    paid = allowed - allowed * rng.randint(0, 20) // 100
    if decided > as_of:
        return {
            "adjudicated_date": None,
            "status": "PENDING",
            "allowed_amount": None,
            "paid_amount": None,
            "denial_reason_code": "",
        }
    if denied:
        return {
            "adjudicated_date": decided,
            "status": "DENIED",
            "allowed_amount": 0,
            "paid_amount": 0,
            "denial_reason_code": reason,
        }
    return {
        "adjudicated_date": decided,
        "status": "PAID",
        "allowed_amount": allowed,
        "paid_amount": paid,
        "denial_reason_code": "",
    }


def correct(rng: Random, claim: Claim, prices: dict, as_of: date) -> Claim | None:
    """The next version of an adjudicated claim, or None if it would be in the future."""
    resubmitted = claim.adjudicated_date + timedelta(days=rng.randint(1, 10))
    if resubmitted > as_of:
        return None
    first = claim.lines[0]
    changed = replace(
        first, units=first.units + 1, charge=first.charge + prices[first.procedure_code]
    )
    new_lines = (changed, *claim.lines[1:])
    new_total = sum(line.charge for line in new_lines)
    return replace(
        claim,
        claim_version=claim.claim_version + 1,
        submitted_date=resubmitted,
        total_charge=new_total,
        lines=new_lines,
        **_adjudicate(rng, resubmitted, new_total, claim.facility_code, as_of),
    )


def build_claims(
    rng: Random, config: GeneratorConfig, reference: dict, count: int, first_number: int = 1
) -> list[Claim]:
    """Build one batch. Claim numbers continue from `first_number`, so they are unique."""
    prices = {p["procedure_code"]: to_cents(p["unit_price"]) for p in reference["procedure_codes"]}
    codes = list(prices)
    facilities = [f[0] for f in FACILITIES]
    weights = [f[3] for f in FACILITIES]
    patients = {c: FacilityIds("SYN-PAT-", 6, config.patients, i) for i, c in enumerate(facilities)}
    providers = {
        c: FacilityIds("SYN-PRV-", 5, config.providers, i) for i, c in enumerate(facilities)
    }
    days = (config.service_end - config.service_start).days

    claims: list[Claim] = []
    for number in range(first_number, first_number + count):
        facility = rng.choices(facilities, weights)[0]
        service = config.service_start + timedelta(days=rng.randint(0, days))
        submitted = min(service + timedelta(days=rng.randint(0, 10)), config.as_of)
        lines = []
        for line_number in range(1, rng.randint(1, 9) + 1):
            code = rng.choice(codes)
            units = rng.randint(1, 3)
            lines.append(Line(line_number, code, units, prices[code] * units))
        total = sum(line.charge for line in lines)
        claim = Claim(
            facility_code=facility,
            claim_number=f"SYN-CLM-{number:07d}",
            claim_version=1,
            patient_id=rng.choice(patients[facility]),
            payer_id=f"SYN-PAY-{rng.randint(1, 12):02d}",
            provider_id=rng.choice(providers[facility]),
            diagnosis_code=f"SYN-DX-{rng.randint(1, 100):03d}",
            service_date=service,
            submitted_date=submitted,
            total_charge=total,
            lines=tuple(lines),
            **_adjudicate(rng, submitted, total, facility, config.as_of),
        )
        claims.append(claim)

        # Some adjudicated claims are corrected and resubmitted as version 2.
        adjust = rng.random() < config.adjustment_rate
        if adjust and claim.adjudicated_date:
            corrected = correct(rng, claim, prices, config.as_of)
            if corrected:
                claims.append(corrected)
    return claims


def build_events(rng: Random, claims: list[Claim], first_id: int = 1) -> list[dict]:
    """Status history for each claim version, ordered by event time."""

    def moment(day: date, hour: int) -> str:
        stamp = datetime.combine(day, time(hour, rng.randint(0, 59), rng.randint(0, 59)))
        return stamp.isoformat() + "Z"

    events = []
    for claim in claims:
        history = [
            ("SUBMITTED", moment(claim.submitted_date, 8)),
            ("ACCEPTED", moment(claim.submitted_date, 12)),
        ]
        if claim.adjudicated_date:
            history.append((claim.status, moment(claim.adjudicated_date, 16)))
        for status, event_time in history:
            events.append(
                {
                    "facility_code": claim.facility_code,
                    "claim_number": claim.claim_number,
                    "claim_version": claim.claim_version,
                    "status": status,
                    "event_time": event_time,
                }
            )
    events.sort(key=lambda e: (e["event_time"], e["claim_number"], e["claim_version"]))
    return [
        {"event_id": f"SYN-EVT-{i:08d}", **event} for i, event in enumerate(events, start=first_id)
    ]
