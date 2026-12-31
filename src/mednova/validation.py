"""Profile the source files and report rule violations.

This reads only the files, as a real consumer would. It does not look at the defect
manifest until the end, when the two are compared.
"""

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

from mednova.money import to_cents

Key = tuple[str, str, int]


def _read_csv(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _read_ndjson(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle]


def read_claims(root: Path) -> tuple[dict[Key, list[dict]], dict[Key, set[tuple]]]:
    """Return claim headers and distinct lines per claim key, in one common shape."""
    headers: dict[Key, list[dict]] = defaultdict(list)
    lines: dict[Key, set[tuple]] = defaultdict(set)

    for path in sorted(root.glob("claims/*/claims.csv")):
        for row in _read_csv(path):
            headers[row["facility_code"], row["claim_number"], int(row["claim_version"])].append(
                row
            )
        for row in _read_csv(path.with_name("claim_lines.csv")):
            key = row["facility_code"], row["claim_number"], int(row["claim_version"])
            lines[key].add(
                (
                    int(row["line_number"]),
                    row["procedure_code"],
                    int(row["units"]),
                    to_cents(row["charge_amount"]),
                )
            )

    for path in sorted(root.glob("claims/*/claims.ndjson")):
        for doc in _read_ndjson(path):
            key = doc["facilityCode"], doc["claimId"], doc["version"]
            headers[key].append(
                {
                    "patient_id": doc["member"]["patientId"],
                    "payer_id": doc["payerId"],
                    "provider_id": doc["billingProviderId"],
                    "diagnosis_code": doc["diagnosisCode"],
                    "service_date": doc["dates"]["service"],
                    "submitted_date": doc["dates"]["submitted"],
                    "adjudicated_date": doc["dates"]["adjudicated"] or "",
                    "status": doc["status"],
                    "total_charge": doc["amounts"]["billed"],
                    "allowed_amount": doc["amounts"]["allowed"] or "",
                    "paid_amount": doc["amounts"]["paid"] or "",
                    "denial_reason_code": doc["denialReason"] or "",
                }
            )
            for x in doc["lines"]:
                lines[key].add(
                    (x["lineNumber"], x["procedureCode"], x["units"], to_cents(x["chargeAmount"]))
                )
    return headers, lines


def find_violations(root: Path) -> set[tuple[str, str, str, int]]:
    """Return (defect_type, facility, claim_number, version) for every rule broken."""
    root = Path(root)
    reference = root / "reference"
    facilities = {r["facility_code"] for r in _read_csv(reference / "facilities.csv")}
    payers = {r["payer_id"] for r in _read_csv(reference / "payers.csv")}
    procedures = {r["procedure_code"] for r in _read_csv(reference / "procedure_codes.csv")}
    headers, lines = read_claims(root)

    found = set()
    for key, records in headers.items():
        head = records[0]
        broken = []
        if len(records) > 1:
            identical = all(r == head for r in records)
            broken.append("exact_duplicate" if identical else "conflicting_duplicate")
        if not all(head[f] for f in ("patient_id", "payer_id", "service_date")):
            broken.append("missing_patient_id")
        if any(charge < 0 or units <= 0 for _, _, units, charge in lines[key]):
            broken.append("negative_charge")
        if any(code not in procedures for _, code, _, _ in lines[key]):
            broken.append("unknown_procedure")
        if abs(sum(x[3] for x in lines[key]) - to_cents(head["total_charge"])) > 1:
            broken.append("total_mismatch")
        # ISO dates compare correctly as text.
        dates = [head["service_date"], head["submitted_date"], head["adjudicated_date"]]
        present = [d for d in dates if d]
        if present != sorted(present):
            broken.append("date_order")
        if head["payer_id"] not in payers or key[0] not in facilities:
            broken.append("unknown_payer")
        paid, allowed = head["paid_amount"], head["allowed_amount"]
        if paid and allowed and to_cents(paid) > to_cents(allowed):
            broken.append("paid_exceeds_allowed")
        found.update((name, *key) for name in broken)
    return found


def read_manifest(root: Path) -> set[tuple[str, str, str, int]]:
    return {
        (r["defect_type"], r["facility_code"], r["claim_number"], int(r["claim_version"]))
        for r in _read_csv(Path(root) / "manifest" / "defects.csv")
    }


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m mednova.validation")
    parser.add_argument("root", type=Path, nargs="?", default=Path("data/raw"))
    root = parser.parse_args().root

    found, expected = find_violations(root), read_manifest(root)
    counts = Counter(name for name, *_ in found)
    for name in sorted(counts):
        print(f"{name:>24}: {counts[name]:,}")
    missed, unexpected = expected - found, found - expected
    print(
        f"injected={len(expected)} detected={len(found)} "
        f"missed={len(missed)} unexpected={len(unexpected)}"
    )
    return 1 if missed or unexpected else 0


if __name__ == "__main__":
    sys.exit(main())
