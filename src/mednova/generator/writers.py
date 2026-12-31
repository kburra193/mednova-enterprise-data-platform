"""Write the source files. Output bytes are identical for identical settings."""

import csv
import hashlib
import json
from dataclasses import asdict
from pathlib import Path
from random import Random

from mednova.generator.claims import Claim, build_claims, build_events
from mednova.generator.config import GeneratorConfig
from mednova.generator.defects import inject_defects
from mednova.generator.reference import FACILITIES, build_reference
from mednova.money import to_text

CLAIM_COLUMNS = [
    "facility_code",
    "claim_number",
    "claim_version",
    "patient_id",
    "payer_id",
    "provider_id",
    "diagnosis_code",
    "service_date",
    "submitted_date",
    "adjudicated_date",
    "status",
    "total_charge",
    "allowed_amount",
    "paid_amount",
    "denial_reason_code",
]
LINE_COLUMNS = [
    "facility_code",
    "claim_number",
    "claim_version",
    "line_number",
    "procedure_code",
    "units",
    "charge_amount",
]


def _money(cents: int | None) -> str:
    return "" if cents is None else to_text(cents)


def _csv_claim(c: Claim) -> dict:
    row = {name: getattr(c, name) for name in CLAIM_COLUMNS}
    row.update(
        adjudicated_date=c.adjudicated_date or "",
        total_charge=_money(c.total_charge),
        allowed_amount=_money(c.allowed_amount),
        paid_amount=_money(c.paid_amount),
    )
    return row


def _csv_lines(c: Claim) -> list[dict]:
    return [
        {
            "facility_code": c.facility_code,
            "claim_number": c.claim_number,
            "claim_version": c.claim_version,
            "line_number": x.line_number,
            "procedure_code": x.procedure_code,
            "units": x.units,
            "charge_amount": to_text(x.charge),
        }
        for x in c.lines
    ]


def _json_claim(c: Claim) -> dict:
    """The JSON hospitals use different, nested field names, as real sources often do."""
    return {
        "facilityCode": c.facility_code,
        "claimId": c.claim_number,
        "version": c.claim_version,
        "member": {"patientId": c.patient_id},
        "payerId": c.payer_id,
        "billingProviderId": c.provider_id,
        "diagnosisCode": c.diagnosis_code,
        "dates": {
            "service": c.service_date.isoformat(),
            "submitted": c.submitted_date.isoformat(),
            "adjudicated": c.adjudicated_date.isoformat() if c.adjudicated_date else None,
        },
        "status": c.status,
        # Amounts are strings so that no reader silently turns money into floating point.
        "amounts": {
            "billed": to_text(c.total_charge),
            "allowed": _money(c.allowed_amount) or None,
            "paid": _money(c.paid_amount) or None,
        },
        "denialReason": c.denial_reason_code or None,
        "lines": [
            {
                "lineNumber": x.line_number,
                "procedureCode": x.procedure_code,
                "units": x.units,
                "chargeAmount": to_text(x.charge),
            }
            for x in c.lines
        ],
    }


def _write_csv(path: Path, columns: list[str], rows: list[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def _write_ndjson(path: Path, rows: list[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, separators=(",", ":")) + "\n")
    return len(rows)


def generate(config: GeneratorConfig, out: Path) -> dict:
    """Write all datasets under `out` and return the manifest summary."""
    out = Path(out)

    # One random stream per concern: changing defect rates leaves the clean data unchanged.
    def stream(name: str) -> Random:
        return Random(f"{config.seed}:{name}")

    reference = build_reference(stream("reference"), config.patients, config.providers)
    claims = build_claims(stream("claims"), config, reference)
    events = build_events(stream("events"), claims)
    delivered, defects = inject_defects(stream("defects"), claims, config)

    rows: dict[str, int] = {}
    for name, table in reference.items():
        rows[f"reference/{name}.csv"] = _write_csv(
            out / "reference" / f"{name}.csv", list(table[0]), table
        )

    for code, _, source_format, _ in FACILITIES:
        mine = [c for c in delivered if c.facility_code == code]
        folder = f"claims/{code}"
        if source_format == "csv":
            rows[f"{folder}/claims.csv"] = _write_csv(
                out / folder / "claims.csv", CLAIM_COLUMNS, [_csv_claim(c) for c in mine]
            )
            rows[f"{folder}/claim_lines.csv"] = _write_csv(
                out / folder / "claim_lines.csv",
                LINE_COLUMNS,
                [line for c in mine for line in _csv_lines(c)],
            )
        else:
            rows[f"{folder}/claims.ndjson"] = _write_ndjson(
                out / folder / "claims.ndjson", [_json_claim(c) for c in mine]
            )

    rows["events/claim_status_events.ndjson"] = _write_ndjson(
        out / "events" / "claim_status_events.ndjson", events
    )
    rows["manifest/defects.csv"] = _write_csv(
        out / "manifest" / "defects.csv",
        ["defect_type", "rule_id", "facility_code", "claim_number", "claim_version"],
        defects,
    )

    summary = {
        "settings": {
            k: (v if isinstance(v, int | float | dict) else str(v))
            for k, v in asdict(config).items()
        },
        "unique_claims": len({c.claim_number for c in claims}),
        "claim_versions": len(claims),
        "delivered_claim_records": len(delivered),
        "events": len(events),
        "injected_defects": len(defects),
        "files": {
            name: {"rows": count, "sha256": hashlib.sha256((out / name).read_bytes()).hexdigest()}
            for name, count in sorted(rows.items())
        },
    }
    (out / "manifest" / "manifest.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n"
    )
    return summary
