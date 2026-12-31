"""Counting rules: every input record must end in exactly one outcome.

input = accepted + duplicate + quarantined + orphan

accepted     one copy of a record that passed every blocking rule
duplicate    extra identical copies of an accepted record (dropped, but kept for audit)
quarantined  every copy of a record that broke a blocking rule
orphan       claim lines whose claim header never arrived (also written to quarantine)
"""

OUTCOMES = ("accepted", "duplicate", "quarantined", "orphan")


class ReconciliationError(RuntimeError):
    pass


def check(counts: dict[str, dict[str, int]]) -> dict[str, dict]:
    """Add a `balanced` flag per dataset."""
    return {
        dataset: {**row, "balanced": row["input"] == sum(row.get(o, 0) for o in OUTCOMES)}
        for dataset, row in counts.items()
    }


def require_balanced(checked: dict[str, dict]) -> None:
    broken = {name: row for name, row in checked.items() if not row["balanced"]}
    if broken:
        raise ReconciliationError(f"counts do not balance: {broken}")
