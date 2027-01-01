"""Reference data: facilities, payers, providers, patients and code lists. All invented."""

from collections.abc import Sequence
from random import Random

from mednova.money import to_text

# code, name, source format, relative claim volume
FACILITIES = [
    ("HSP01", "MedNova North Hospital", "csv", 28),
    ("HSP02", "MedNova South Hospital", "csv", 22),
    ("HSP03", "MedNova East Hospital", "csv", 20),
    ("HSP04", "MedNova West Hospital", "json", 18),
    ("HSP05", "MedNova Central Hospital", "json", 12),
]
PAYER_TYPES = ["COMMERCIAL", "MEDICARE_LIKE", "MEDICAID_LIKE"]
SPECIALTIES = ["EMERGENCY", "CARDIOLOGY", "ORTHOPEDICS", "ONCOLOGY", "PRIMARY_CARE"]
DENIAL_REASONS = [
    ("SYN-DR-01", "Missing prior authorization"),
    ("SYN-DR-02", "Member not eligible"),
    ("SYN-DR-03", "Coding inconsistency"),
    ("SYN-DR-04", "Duplicate submission"),
    ("SYN-DR-05", "Filing limit exceeded"),
    ("SYN-DR-06", "Not medically necessary"),
]


class FacilityIds(Sequence):
    """The ids that belong to one facility, computed on demand instead of stored in a list.

    Id number i belongs to facility i % 5, so each facility's ids are every fifth number.
    """

    def __init__(self, prefix: str, width: int, count: int, facility_index: int) -> None:
        self.prefix, self.width = prefix, width
        self.numbers = range(facility_index or len(FACILITIES), count + 1, len(FACILITIES))

    def __len__(self) -> int:
        return len(self.numbers)

    def __getitem__(self, index: int) -> str:
        return f"{self.prefix}{self.numbers[index]:0{self.width}d}"


def build_reference(rng: Random, patients: int, providers: int) -> dict[str, list[dict]]:
    codes = [f[0] for f in FACILITIES]
    return {
        "facilities": [
            {"facility_code": code, "facility_name": name, "source_format": fmt}
            for code, name, fmt, _ in FACILITIES
        ],
        "payers": [
            {
                "payer_id": f"SYN-PAY-{i:02d}",
                "payer_name": f"Synthetic Payer {i:02d}",
                "payer_type": PAYER_TYPES[(i - 1) % 3],
            }
            for i in range(1, 13)
        ],
        # Assigning round-robin guarantees every facility has providers and patients.
        "providers": [
            {
                "provider_id": f"SYN-PRV-{i:05d}",
                "facility_code": codes[i % 5],
                "specialty": rng.choice(SPECIALTIES),
            }
            for i in range(1, providers + 1)
        ],
        # Data minimisation: no names or addresses, because nothing downstream needs them.
        "patients": [
            {
                "patient_id": f"SYN-PAT-{i:06d}",
                "facility_code": codes[i % 5],
                "birth_year": rng.randint(1935, 2025),
                "sex": rng.choice(["F", "M", "U"]),
            }
            for i in range(1, patients + 1)
        ],
        "procedure_codes": [
            {"procedure_code": f"SYN-PR-{i:03d}", "unit_price": to_text(rng.randint(25, 900) * 100)}
            for i in range(1, 201)
        ],
        "diagnosis_codes": [{"diagnosis_code": f"SYN-DX-{i:03d}"} for i in range(1, 101)],
        "denial_reasons": [
            {"denial_reason_code": code, "description": text} for code, text in DENIAL_REASONS
        ],
    }
