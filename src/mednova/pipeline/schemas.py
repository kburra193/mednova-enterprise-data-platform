"""Explicit schemas. Every source value is read as text first, then cast in Silver.

Spark could infer types by scanning the data, but inference costs an extra pass and can
change from one delivery to the next. A declared schema is a contract.
"""

from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from mednova.pipeline.files import CLAIM_FIELDS

CORRUPT = "_corrupt"
MONEY = "decimal(12,2)"
PARSE_OPTIONS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT}
STATUSES = ["PENDING", "PAID", "DENIED"]
REQUIRED_CLAIM_FIELDS = [
    "facility_code",
    "claim_number",
    "claim_version",
    "patient_id",
    "payer_id",
    "provider_id",
    "service_date",
    "submitted_date",
    "status",
    "total_charge",
]
DATE_FIELDS = ["service_date", "submitted_date", "adjudicated_date"]
MONEY_FIELDS = ["total_charge", "allowed_amount", "paid_amount"]
EVENT_FIELDS = [
    "event_id",
    "facility_code",
    "claim_number",
    "claim_version",
    "status",
    "event_time",
]
assert set(REQUIRED_CLAIM_FIELDS) <= set(CLAIM_FIELDS)


def _strings(*names: str) -> list[StructField]:
    return [StructField(name, StringType()) for name in names]


def csv_ddl(columns: list[str]) -> str:
    return ", ".join(f"{name} STRING" for name in [*columns, CORRUPT])


JSON_LINE = StructType(_strings("lineNumber", "procedureCode", "units", "chargeAmount"))

JSON_CLAIM = StructType(
    [
        *_strings("facilityCode", "claimId", "version"),
        StructField("member", StructType(_strings("patientId"))),
        *_strings("payerId", "billingProviderId", "diagnosisCode", "status", "denialReason"),
        StructField("dates", StructType(_strings("service", "submitted", "adjudicated"))),
        StructField("amounts", StructType(_strings("billed", "allowed", "paid"))),
        StructField("lines", ArrayType(JSON_LINE)),
        *_strings(CORRUPT),
    ]
)

JSON_EVENT = StructType(_strings(*EVENT_FIELDS, CORRUPT))

# Common column name -> path inside the JSON layout
JSON_TO_COMMON = {
    "facility_code": "facilityCode",
    "claim_number": "claimId",
    "claim_version": "version",
    "patient_id": "member.patientId",
    "payer_id": "payerId",
    "provider_id": "billingProviderId",
    "diagnosis_code": "diagnosisCode",
    "service_date": "dates.service",
    "submitted_date": "dates.submitted",
    "adjudicated_date": "dates.adjudicated",
    "status": "status",
    "total_charge": "amounts.billed",
    "allowed_amount": "amounts.allowed",
    "paid_amount": "amounts.paid",
    "denial_reason_code": "denialReason",
}
