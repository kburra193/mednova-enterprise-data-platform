"""Write the source files. Output bytes are identical for identical settings."""

import csv
import hashlib
import json
from dataclasses import asdict, replace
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


class CsvSink:
    """Append rows batch by batch, so memory use does not grow with the dataset."""

    def __init__(self, path: Path, columns: list[str]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = path.open("w", encoding="utf-8", newline="")
        self.writer = csv.DictWriter(self.handle, fieldnames=columns, lineterminator="\n")
        self.writer.writeheader()
        self.rows = 0

    def write(self, rows: list[dict]) -> None:
        self.writer.writerows(rows)
        self.rows += len(rows)


class NdjsonSink:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = path.open("w", encoding="utf-8", newline="\n")
        self.rows = 0

    def write(self, rows: list[dict]) -> None:
        for row in rows:
            self.handle.write(json.dumps(row, separators=(",", ":")) + "\n")
        self.rows += len(rows)


DEFECT_COLUMNS = ["defect_type", "rule_id", "facility_code", "claim_number", "claim_version"]


def open_sinks(out: Path) -> dict:
    sinks: dict = {}
    for code, _, source_format, _ in FACILITIES:
        folder = f"claims/{code}"
        if source_format == "csv":
            sinks[f"{folder}/claims.csv"] = CsvSink(out / folder / "claims.csv", CLAIM_COLUMNS)
            sinks[f"{folder}/claim_lines.csv"] = CsvSink(
                out / folder / "claim_lines.csv", LINE_COLUMNS
            )
        else:
            sinks[f"{folder}/claims.ndjson"] = NdjsonSink(out / folder / "claims.ndjson")
    sinks["events/claim_status_events.ndjson"] = NdjsonSink(
        out / "events" / "claim_status_events.ndjson"
    )
    sinks["manifest/defects.csv"] = CsvSink(out / "manifest" / "defects.csv", DEFECT_COLUMNS)
    return sinks


def write_batch(sinks: dict, delivered: list[Claim], events: list[dict], defects: list[dict]):
    for code, _, source_format, _ in FACILITIES:
        mine = [c for c in delivered if c.facility_code == code]
        folder = f"claims/{code}"
        if source_format == "csv":
            sinks[f"{folder}/claims.csv"].write([_csv_claim(c) for c in mine])
            sinks[f"{folder}/claim_lines.csv"].write([line for c in mine for line in _csv_lines(c)])
        else:
            sinks[f"{folder}/claims.ndjson"].write([_json_claim(c) for c in mine])
    sinks["events/claim_status_events.ndjson"].write(events)
    sinks["manifest/defects.csv"].write(defects)


def finish(out: Path, config: GeneratorConfig, sinks: dict, totals: dict) -> dict:
    """Close the files and write the manifest summary."""
    for sink in sinks.values():
        sink.handle.close()
    settings = {
        k: (v if isinstance(v, int | float | dict) else str(v)) for k, v in asdict(config).items()
    }
    files = {}
    for name, sink in sorted(sinks.items()):
        with (out / name).open("rb") as handle:  # read in chunks, not all at once
            files[name] = {
                "rows": sink.rows,
                "sha256": hashlib.file_digest(handle, "sha256").hexdigest(),
            }
    summary = {"settings": settings, **totals, "files": files}
    (out / "manifest" / "manifest.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n"
    )
    return summary


def batch_stream(config: GeneratorConfig, name: str, batch: int) -> Random:
    """Batch 0 keeps the original seed names, so a 1x dataset is unchanged."""
    suffix = f":{batch}" if batch else ""
    return Random(f"{config.seed}:{name}{suffix}")


def generate(config: GeneratorConfig, out: Path) -> dict:
    """Write all datasets under `out` and return the manifest summary."""
    out = Path(out)

    # One random stream per concern: changing defect rates leaves the clean data unchanged.
    reference = build_reference(
        Random(f"{config.seed}:reference"), config.patients, config.providers
    )
    sinks = open_sinks(out)
    for name, table in reference.items():
        sink = sinks[f"reference/{name}.csv"] = CsvSink(
            out / "reference" / f"{name}.csv", list(table[0])
        )
        sink.write(table)
    del reference["patients"]  # claims compute patient ids, so the rows can be freed

    totals = dict.fromkeys(
        [
            "unique_claims",
            "claim_versions",
            "delivered_claim_records",
            "events",
            "injected_defects",
        ],
        0,
    )
    for batch, start in enumerate(range(0, config.claims, config.batch_size)):
        count = min(config.batch_size, config.claims - start)
        part = replace(config, claims=max(count, 5))
        claims = build_claims(
            batch_stream(config, "claims", batch), config, reference, count, start + 1
        )
        events = build_events(batch_stream(config, "events", batch), claims, totals["events"] + 1)
        delivered, defects = inject_defects(batch_stream(config, "defects", batch), claims, part)
        write_batch(sinks, delivered, events, defects)
        totals["unique_claims"] += count
        totals["claim_versions"] += len(claims)
        totals["delivered_claim_records"] += len(delivered)
        totals["events"] += len(events)
        totals["injected_defects"] += len(defects)
    return finish(out, config, sinks, totals)
