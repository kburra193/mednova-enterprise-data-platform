import tomllib
from dataclasses import dataclass, field, fields, replace
from datetime import date
from pathlib import Path

DEFECT_TYPES = {
    "missing_patient_id": "DQ-01",
    "exact_duplicate": "DQ-02",
    "conflicting_duplicate": "DQ-02",
    "negative_charge": "DQ-03",
    "unknown_procedure": "DQ-04",
    "total_mismatch": "DQ-05",
    "date_order": "DQ-06",
    "unknown_payer": "DQ-07",
    "paid_exceeds_allowed": "DQ-09",
}


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    claims: int = 17_000
    patients: int = 12_000
    providers: int = 2_000
    service_start: date = date(2026, 10, 1)
    service_end: date = date(2026, 12, 29)
    as_of: date = date(2026, 12, 31)
    adjustment_rate: float = 0.03
    batch_size: int = 17_000  # claims held in memory at once; part of what makes output repeatable
    defect_rates: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if min(self.claims, self.patients, self.providers) < 5:
            raise ValueError("claims, patients and providers must each be at least 5")
        if self.batch_size < 5:
            raise ValueError("batch_size must be at least 5")
        if not self.service_start <= self.service_end <= self.as_of:
            raise ValueError("dates must satisfy service_start <= service_end <= as_of")
        unknown = set(self.defect_rates) - set(DEFECT_TYPES)
        if unknown:
            raise ValueError(f"unknown defect types: {sorted(unknown)}")
        rates = [self.adjustment_rate, *self.defect_rates.values()]
        if any(not 0 <= rate <= 1 for rate in rates):
            raise ValueError("rates must be between 0 and 1")
        if sum(self.defect_rates.values()) > 0.5:
            raise ValueError("defect rates must add up to 0.5 or less")


SCALES = (1, 10, 25, 50, 100)


def scaled(config: GeneratorConfig, scale: int) -> GeneratorConfig:
    """Multiply claims and patients. Providers stay fixed: there are still five hospitals."""
    if scale < 1:
        raise ValueError("scale must be at least 1")
    return replace(config, claims=config.claims * scale, patients=config.patients * scale)


def load_config(path: Path | None = None, **overrides) -> GeneratorConfig:
    values: dict = {}
    if path is not None:
        values = tomllib.loads(Path(path).read_text(encoding="utf-8"))
        unknown = set(values) - {f.name for f in fields(GeneratorConfig)}
        if unknown:
            raise ValueError(f"unknown settings: {sorted(unknown)}")
    values.update({k: v for k, v in overrides.items() if v is not None})
    return GeneratorConfig(**values)
