"""Silver: one common, typed, validated and deduplicated shape.

Everything here is a *transformation*: it builds a plan and computes nothing until an
*action* (count, collect, write) asks for a result.
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from mednova.pipeline import schemas as s
from mednova.pipeline.files import CLAIM_FIELDS, LINE_FIELDS, REFERENCE_TABLES

LINEAGE = ["source_file", "file_id", "ingested_at", "source_facility", "raw_record"]
KEY = ["facility_code", "claim_number", "claim_version"]


def _blank_to_null(column: Column) -> Column:
    return F.when(F.trim(column) != "", column)


def _reasons(*rules: tuple[str, Column]) -> Column:
    """Collect the code of every rule that fired. A null condition means "did not fire"."""
    return F.array_compact(F.array(*[F.when(condition, F.lit(code)) for code, condition in rules]))


def _any(conditions: list[Column]) -> Column:
    result = F.lit(False)
    for condition in conditions:
        result = result | condition
    return result


def _record_key(*columns: str) -> Column:
    return F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("?")) for c in columns])


# ---------------------------------------------------------------- reading both layouts


def parse_csv(bronze: DataFrame, dataset: str, columns: list[str]) -> DataFrame:
    parsed = F.from_csv("raw_record", s.csv_ddl(columns), s.PARSE_OPTIONS)
    return (
        bronze.where(F.col("dataset") == dataset)
        .withColumn("r", parsed)
        .select(
            *[_blank_to_null(F.col(f"r.{c}")).alias(c) for c in columns],
            F.col(f"r.{s.CORRUPT}").alias(s.CORRUPT),
            *LINEAGE,
        )
    )


def parse_json_claims(bronze: DataFrame) -> DataFrame:
    """Rename the nested JSON fields to the common names."""
    parsed = F.from_json("raw_record", s.JSON_CLAIM, s.PARSE_OPTIONS)
    lines = F.transform(
        F.col("r.lines"),
        lambda x: F.struct(
            x["lineNumber"].alias("line_number"),
            x["procedureCode"].alias("procedure_code"),
            x["units"].alias("units"),
            x["chargeAmount"].alias("charge_amount"),
        ),
    )
    return (
        bronze.where(F.col("dataset") == "claims_json")
        .withColumn("r", parsed)
        .select(
            *[_blank_to_null(F.col(f"r.{s.JSON_TO_COMMON[c]}")).alias(c) for c in CLAIM_FIELDS],
            F.col(f"r.{s.CORRUPT}").alias(s.CORRUPT),
            lines.alias("lines"),
            *LINEAGE,
        )
    )


def normalise_claims(bronze: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Return (claim records, line occurrences per claim, CSV line rows)."""
    csv_claims = parse_csv(bronze, "claims_csv", CLAIM_FIELDS)
    csv_lines = parse_csv(bronze, "claim_lines_csv", LINE_FIELDS)
    json_claims = parse_json_claims(bronze)

    # CSV sends lines in a separate file. array_distinct removes lines that were resent.
    grouped = csv_lines.groupBy(*KEY).agg(
        F.array_sort(F.array_distinct(F.collect_list(F.struct(*LINE_FIELDS[3:])))).alias("lines")
    )
    from_csv = csv_claims.join(grouped, KEY, "left")
    from_json = json_claims.withColumn("lines", F.array_sort(F.array_distinct("lines")))

    occurrences = (
        csv_lines.groupBy(*KEY)
        .agg(F.count(F.lit(1)).alias("occurrences"))
        .unionByName(
            json_claims.groupBy(*KEY).agg(
                F.sum(F.coalesce(F.size("lines"), F.lit(0))).alias("occurrences")
            )
        )
    )
    return from_csv.unionByName(from_json), occurrences, csv_lines


# ---------------------------------------------------------------- claims


def classify_claims(records: DataFrame, facilities: list[str], payers: list[str]) -> DataFrame:
    """Type every claim record and decide whether it is accepted, duplicate or quarantined."""
    typed_lines = F.transform(
        "lines",
        lambda x: F.struct(
            x["line_number"].try_cast("int").alias("line_number"),
            x["procedure_code"].alias("procedure_code"),
            x["units"].try_cast("int").alias("units"),
            x["charge_amount"].try_cast(s.MONEY).alias("charge_amount"),
        ),
    )
    frame = (
        records
        # A fingerprint of the business content: equal fingerprints mean identical claims.
        .withColumn("payload_hash", F.sha2(F.to_json(F.struct(*CLAIM_FIELDS, "lines")), 256))
        .withColumn("record_key", _record_key(*KEY))
        .withColumn("typed_lines", typed_lines)
        .select(
            "*",
            F.col("claim_version").try_cast("int").alias("version"),
            *[F.col(c).try_cast("date").alias(f"{c}_typed") for c in s.DATE_FIELDS],
            *[F.col(c).try_cast(s.MONEY).alias(f"{c}_typed") for c in s.MONEY_FIELDS],
        )
    )

    missing = _any([F.col(c).isNull() for c in s.REQUIRED_CLAIM_FIELDS])
    unparseable = _any(
        [
            F.col(c).isNotNull() & F.col(f"{c}_typed").isNull()
            for c in [*s.DATE_FIELDS, *s.MONEY_FIELDS]
        ]
        + [
            F.col("claim_version").isNotNull() & F.col("version").isNull(),
            ~F.col("status").isin(s.STATUSES),
            F.exists(
                "typed_lines",
                lambda x: (
                    x["line_number"].isNull() | x["units"].isNull() | x["charge_amount"].isNull()
                ),
            ),
        ]
    )
    negative = (F.col("total_charge_typed") < 0) | F.exists(
        "typed_lines", lambda x: (x["units"] <= 0) | (x["charge_amount"] < 0)
    )
    line_total = F.aggregate(
        "typed_lines",
        F.lit(0).cast(s.MONEY),
        lambda total, x: (total + F.coalesce(x["charge_amount"], F.lit(0))).cast(s.MONEY),
    )
    mismatch = F.abs(F.col("total_charge_typed") - F.coalesce(line_total, F.lit(0))) > 0.01
    repeated_line_numbers = F.size("lines") > F.size(
        F.array_distinct(F.transform("lines", lambda x: x["line_number"]))
    )
    date_order = (F.col("submitted_date_typed") < F.col("service_date_typed")) | (
        F.col("adjudicated_date_typed") < F.col("submitted_date_typed")
    )
    unknown_reference = (
        ~F.col("payer_id").isin(payers)
        | ~F.col("facility_code").isin(facilities)
        | (F.col("facility_code") != F.col("source_facility"))
    )

    # Window functions compare records that share a key. They cause a shuffle.
    same_key = Window.partitionBy("record_key")
    complete_key = _any([F.col(c).isNull() for c in KEY]) == F.lit(False)
    conflicting = complete_key & (F.size(F.collect_set("payload_hash").over(same_key)) > 1)
    copy_order = Window.partitionBy("record_key", "payload_hash").orderBy(
        "ingested_at", "source_file", "raw_record"
    )

    return (
        frame.withColumn("conflicting", conflicting | repeated_line_numbers)
        .withColumn("copy_number", F.row_number().over(copy_order))
        .withColumn(
            "reason_codes",
            _reasons(
                ("DQ-00", F.col(s.CORRUPT).isNotNull()),
                ("DQ-01", missing),
                ("DQ-02", F.col("conflicting")),
                ("DQ-03", negative),
                ("DQ-05", mismatch),
                ("DQ-06", date_order),
                ("DQ-07", unknown_reference),
                ("DQ-11", unparseable),
            ),
        )
        .withColumn(
            "outcome",
            F.when(F.size("reason_codes") > 0, "quarantined")
            .when(F.col("copy_number") > 1, "duplicate")
            .otherwise("accepted"),
        )
    )


def silver_claims(classified: DataFrame, procedures: list[str], diagnoses: list[str]) -> DataFrame:
    """Accepted claims with version flags and non-blocking warnings. Still carries lines."""
    # The highest version ever received, including versions that were quarantined.
    received = classified.groupBy("facility_code", "claim_number").agg(
        F.max("version").alias("max_received_version")
    )
    claim = Window.partitionBy("facility_code", "claim_number")
    unknown_code = F.coalesce(~F.col("diagnosis_code").isin(diagnoses), F.lit(False)) | F.exists(
        "typed_lines", lambda x: ~x["procedure_code"].isin(procedures)
    )

    return (
        classified.where(F.col("outcome") == "accepted")
        .join(received, ["facility_code", "claim_number"], "left")
        .withColumn("is_latest_version", F.col("version") == F.max("version").over(claim))
        .select(
            "facility_code",
            "claim_number",
            F.col("version").alias("claim_version"),
            "patient_id",
            "payer_id",
            "provider_id",
            "diagnosis_code",
            *[F.col(f"{c}_typed").alias(c) for c in s.DATE_FIELDS],
            "status",
            *[F.col(f"{c}_typed").alias(c) for c in s.MONEY_FIELDS],
            "denial_reason_code",
            "is_latest_version",
            (F.col("is_latest_version") & (F.col("max_received_version") > F.col("version"))).alias(
                "has_newer_quarantined_version"
            ),
            F.coalesce(unknown_code, F.lit(False)).alias("has_unknown_code"),
            F.coalesce(
                F.col("paid_amount_typed") > F.col("allowed_amount_typed"), F.lit(False)
            ).alias("paid_exceeds_allowed"),
            F.col("source_file").alias("_source_file"),
            F.col("file_id").alias("_file_id"),
            F.col("ingested_at").alias("_ingested_at"),
            F.date_format("service_date_typed", "yyyy-MM").alias("service_month"),
            F.col("typed_lines").alias("lines"),
        )
    )


def silver_lines(claims: DataFrame) -> DataFrame:
    """explode turns the array of lines into one row per line."""
    return (
        claims.select(
            "facility_code",
            "claim_number",
            "claim_version",
            "is_latest_version",
            "service_month",
            F.explode("lines").alias("line"),
        )
        .select("*", "line.*")
        .drop("line")
    )


def line_outcomes(classified: DataFrame, occurrences: DataFrame) -> DataFrame:
    """Claim lines follow their claim: one row per claim key with its line counts."""
    status = classified.groupBy(*KEY).agg(
        F.max((F.col("outcome") == "quarantined").cast("int")).alias("quarantined"),
        F.max(F.when(F.col("outcome") == "accepted", F.size("typed_lines"))).alias("kept"),
    )
    # Renaming one side's columns avoids ambiguity: both sides descend from Bronze.
    status = status.select(*[F.col(c).alias(f"k_{c}") for c in KEY], "quarantined", "kept")
    totals = occurrences.groupBy(*KEY).agg(F.sum("occurrences").alias("occurrences"))
    # eqNullSafe lets records with a missing key part still match each other.
    condition = [F.col(c).eqNullSafe(F.col(f"k_{c}")) for c in KEY]
    joined = totals.join(status, condition, "left")
    return joined.select(
        F.when(F.col("quarantined") == 0, F.col("kept")).otherwise(0).alias("accepted"),
        F.when(F.col("quarantined") == 0, F.col("occurrences") - F.col("kept"))
        .otherwise(0)
        .alias("duplicate"),
        F.when(F.col("quarantined") == 1, F.col("occurrences")).otherwise(0).alias("quarantined"),
        F.when(F.col("quarantined").isNull(), F.col("occurrences")).otherwise(0).alias("orphan"),
    )


def orphan_lines(csv_lines: DataFrame, records: DataFrame) -> DataFrame:
    """left_anti keeps only the lines that have no matching claim header."""
    headers = records.select(*[F.col(c).alias(f"k_{c}") for c in KEY])
    condition = [F.col(c).eqNullSafe(F.col(f"k_{c}")) for c in KEY]
    return csv_lines.join(headers, condition, "left_anti")


# ---------------------------------------------------------------- events and reference data


def classify_events(bronze: DataFrame) -> DataFrame:
    parsed = F.from_json("raw_record", s.JSON_EVENT, s.PARSE_OPTIONS)
    frame = (
        bronze.where(F.col("dataset") == "events")
        .withColumn("r", parsed)
        .select(
            *[_blank_to_null(F.col(f"r.{c}")).alias(c) for c in s.EVENT_FIELDS],
            F.col(f"r.{s.CORRUPT}").alias(s.CORRUPT),
            *LINEAGE,
        )
    )
    frame = (
        frame.withColumn("payload_hash", F.sha2(F.to_json(F.struct(*s.EVENT_FIELDS)), 256))
        .withColumn("version", F.col("claim_version").try_cast("int"))
        .withColumn("time", F.col("event_time").try_cast("timestamp"))
        .withColumn("record_key", _record_key("event_id"))
    )
    conflicting = F.col("event_id").isNotNull() & (
        F.size(F.collect_set("payload_hash").over(Window.partitionBy("record_key"))) > 1
    )
    copy_order = Window.partitionBy("record_key", "payload_hash").orderBy(
        "ingested_at", "source_file", "raw_record"
    )
    return (
        frame.withColumn("copy_number", F.row_number().over(copy_order))
        .withColumn(
            "reason_codes",
            _reasons(
                ("DQ-00", F.col(s.CORRUPT).isNotNull()),
                ("DQ-01", _any([F.col(c).isNull() for c in s.EVENT_FIELDS])),
                ("DQ-02", conflicting),
                (
                    "DQ-11",
                    (F.col("claim_version").isNotNull() & F.col("version").isNull())
                    | (F.col("event_time").isNotNull() & F.col("time").isNull()),
                ),
            ),
        )
        .withColumn(
            "outcome",
            F.when(F.size("reason_codes") > 0, "quarantined")
            .when(F.col("copy_number") > 1, "duplicate")
            .otherwise("accepted"),
        )
    )


def silver_events(classified: DataFrame, claims: DataFrame) -> DataFrame:
    keys = claims.select(*KEY, F.lit(True).alias("has_valid_claim"))
    events = classified.where(F.col("outcome") == "accepted").select(
        "event_id",
        "facility_code",
        "claim_number",
        F.col("version").alias("claim_version"),
        "status",
        F.col("time").alias("event_time"),
        F.date_format("time", "yyyy-MM").alias("event_month"),
    )
    return events.join(keys, KEY, "left").fillna(False, ["has_valid_claim"])


def classify_reference(bronze: DataFrame, table: str) -> DataFrame:
    """Reference files are full snapshots, so only the most recent delivery is used."""
    columns, key = REFERENCE_TABLES[table]
    rows = bronze.where(F.col("dataset") == table)
    latest = rows.orderBy(F.col("ingested_at").desc(), "file_id").select("file_id").first()
    frame = parse_csv(rows.where(F.col("file_id") == latest.file_id), table, columns)
    frame = frame.withColumn("record_key", _record_key(key)).withColumn(
        "payload_hash", F.sha2(F.to_json(F.struct(*columns)), 256)
    )
    conflicting = F.size(F.collect_set("payload_hash").over(Window.partitionBy("record_key"))) > 1
    copy_order = Window.partitionBy("record_key", "payload_hash").orderBy("raw_record")
    return (
        frame.withColumn("copy_number", F.row_number().over(copy_order))
        .withColumn(
            "reason_codes",
            _reasons(
                ("DQ-00", F.col(s.CORRUPT).isNotNull()),
                ("DQ-01", F.col(key).isNull()),
                ("DQ-02", F.col(key).isNotNull() & conflicting),
            ),
        )
        .withColumn(
            "outcome",
            F.when(F.size("reason_codes") > 0, "quarantined")
            .when(F.col("copy_number") > 1, "duplicate")
            .otherwise("accepted"),
        )
    )


def silver_reference(classified: DataFrame, table: str) -> DataFrame:
    casts = {"unit_price": s.MONEY, "birth_year": "int"}
    columns, _ = REFERENCE_TABLES[table]
    return classified.where(F.col("outcome") == "accepted").select(
        *[F.col(c).try_cast(casts[c]).alias(c) if c in casts else F.col(c) for c in columns]
    )


def rejected(classified: DataFrame, dataset: str, outcome: str) -> DataFrame:
    """Common shape for the quarantine and duplicate audit tables."""
    return classified.where(F.col("outcome") == outcome).select(
        F.lit(dataset).alias("dataset"),
        "record_key",
        "reason_codes",
        "raw_record",
        "source_file",
        "file_id",
        "ingested_at",
    )


def empty_rejected(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [],
        (
            "dataset string, record_key string, reason_codes array<string>, raw_record string, "
            "source_file string, file_id string, ingested_at timestamp"
        ),
    )
