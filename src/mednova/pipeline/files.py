"""Find the source files, check their headers and give each file a stable identity."""

import hashlib
from dataclasses import dataclass
from pathlib import Path

CLAIM_FIELDS = [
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
LINE_FIELDS = [
    "facility_code",
    "claim_number",
    "claim_version",
    "line_number",
    "procedure_code",
    "units",
    "charge_amount",
]
# table name -> (columns, key column)
REFERENCE_TABLES = {
    "facilities": (["facility_code", "facility_name", "source_format"], "facility_code"),
    "payers": (["payer_id", "payer_name", "payer_type"], "payer_id"),
    "providers": (["provider_id", "facility_code", "specialty"], "provider_id"),
    "patients": (["patient_id", "facility_code", "birth_year", "sex"], "patient_id"),
    "procedure_codes": (["procedure_code", "unit_price"], "procedure_code"),
    "diagnosis_codes": (["diagnosis_code"], "diagnosis_code"),
    "denial_reasons": (["denial_reason_code", "description"], "denial_reason_code"),
}


class SchemaMismatchError(ValueError):
    """A source file does not match its agreed layout."""


@dataclass(frozen=True)
class SourceFile:
    path: Path
    relative: str
    dataset: str  # claims_csv, claim_lines_csv, claims_json, events or a reference table name
    facility: str  # empty for files that are not facility specific
    header: str | None  # expected CSV header line, None for JSON
    sha256: str

    @property
    def file_id(self) -> str:
        """Same path and same bytes give the same id, which is what makes reruns safe."""
        return hashlib.sha256(f"{self.relative}\n{self.sha256}".encode()).hexdigest()[:16]

    def record_count(self) -> int:
        """Records physically in the file, counted without Spark."""
        with self.path.open("rb") as handle:
            lines = sum(1 for _ in handle)
        return lines - 1 if self.header else lines


def _sha256(path: Path) -> str:
    with path.open("rb") as handle:  # chunked: source files can be very large
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _source(root: Path, path: Path, dataset: str, facility: str, columns) -> SourceFile:
    header = ",".join(columns) if columns else None
    if header:
        with path.open(encoding="utf-8", newline="") as handle:
            actual = handle.readline().rstrip("\r\n")
        if actual != header:
            raise SchemaMismatchError(f"{path}: expected header '{header}', found '{actual}'")
    return SourceFile(
        path,
        path.relative_to(root).as_posix(),
        dataset,
        facility,
        header,
        _sha256(path),
    )


def discover(root: Path) -> list[SourceFile]:
    """List every file to ingest. All headers are checked before anything is written.

    The manifest folder is deliberately ignored: it is the answer key used by tests.
    """
    root = Path(root)
    found = []
    for name, (columns, _) in REFERENCE_TABLES.items():
        path = root / "reference" / f"{name}.csv"
        if not path.is_file():
            raise FileNotFoundError(f"missing reference file: {path}")
        found.append(_source(root, path, name, "", columns))

    for folder in sorted(p for p in (root / "claims").glob("*") if p.is_dir()):
        facility = folder.name
        if (folder / "claims.ndjson").is_file():
            found.append(_source(root, folder / "claims.ndjson", "claims_json", facility, None))
        elif (folder / "claims.csv").is_file() and (folder / "claim_lines.csv").is_file():
            found.append(_source(root, folder / "claims.csv", "claims_csv", facility, CLAIM_FIELDS))
            found.append(
                _source(root, folder / "claim_lines.csv", "claim_lines_csv", facility, LINE_FIELDS)
            )
        else:
            raise FileNotFoundError(f"no complete set of claim files in {folder}")

    events = root / "events" / "claim_status_events.ndjson"
    found.append(_source(root, events, "events", "", None))
    return found
