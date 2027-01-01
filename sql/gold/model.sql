-- Gold star schema in Spark SQL. Each block becomes one table, built in this order.
-- Surrogate keys are hashes of the business key, so a rebuild gives the same keys.
-- Key -1 is the UNKNOWN member and -2 means NOT APPLICABLE, so facts never carry
-- a dangling or null key.

-- name: dim_facility
SELECT xxhash64(facility_code) AS facility_sk, facility_code, facility_name, source_format
FROM facilities
UNION ALL SELECT -1L, 'UNKNOWN', 'Unknown facility', NULL

-- name: dim_payer
SELECT xxhash64(payer_id) AS payer_sk, payer_id, payer_name, payer_type FROM payers
UNION ALL SELECT -1L, 'UNKNOWN', 'Unknown payer', NULL

-- name: dim_provider
SELECT xxhash64(provider_id) AS provider_sk, provider_id, facility_code, specialty FROM providers
UNION ALL SELECT -1L, 'UNKNOWN', NULL, NULL

-- name: dim_patient
SELECT xxhash64(patient_id) AS patient_sk, patient_id, facility_code, birth_year, sex FROM patients
UNION ALL SELECT -1L, 'UNKNOWN', NULL, NULL, NULL

-- name: dim_procedure
SELECT xxhash64(procedure_code) AS procedure_sk, procedure_code, unit_price FROM procedure_codes
UNION ALL SELECT -1L, 'UNKNOWN', NULL

-- name: dim_diagnosis
SELECT xxhash64(diagnosis_code) AS diagnosis_sk, diagnosis_code FROM diagnosis_codes
UNION ALL SELECT -1L, 'UNKNOWN'

-- name: dim_denial_reason
SELECT xxhash64(denial_reason_code) AS denial_reason_sk, denial_reason_code, description
FROM denial_reasons
UNION ALL SELECT -1L, 'UNKNOWN', 'Unknown reason'
UNION ALL SELECT -2L, 'NONE', 'Not denied'

-- name: dim_claim_status
SELECT xxhash64(status) AS status_sk, status
FROM VALUES ('SUBMITTED'), ('ACCEPTED'), ('PENDING'), ('PAID'), ('DENIED') AS s(status)
UNION ALL SELECT -1L, 'UNKNOWN'

-- name: dim_date
WITH bounds AS (
    SELECT MIN(day) AS first_day, MAX(day) AS last_day
    FROM (
        SELECT service_date AS day FROM claim
        UNION ALL SELECT submitted_date FROM claim
        UNION ALL SELECT adjudicated_date FROM claim
        UNION ALL SELECT CAST(event_time AS DATE) FROM claim_event
    )
)
SELECT CAST(date_format(day, 'yyyyMMdd') AS INT) AS date_sk, day AS full_date,
       year(day) AS year, month(day) AS month, date_format(day, 'yyyy-MM') AS year_month
FROM (SELECT explode(sequence(first_day, last_day, INTERVAL 1 DAY)) AS day FROM bounds)
UNION ALL SELECT -1, NULL, NULL, NULL, NULL
UNION ALL SELECT -2, NULL, NULL, NULL, NULL

-- name: fact_claim
-- Grain: one row per claim, using its latest valid version.
-- First-pass measures come from version 1, because a correction must not erase a denial.
WITH first_version AS (
    SELECT facility_code, claim_number, status FROM claim WHERE claim_version = 1
)
SELECT
    xxhash64(c.facility_code, c.claim_number)              AS claim_sk,
    c.claim_number,
    c.claim_version,
    COALESCE(f.facility_sk, -1L)                           AS facility_sk,
    COALESCE(p.payer_sk, -1L)                              AS payer_sk,
    COALESCE(pr.provider_sk, -1L)                          AS provider_sk,
    COALESCE(pa.patient_sk, -1L)                           AS patient_sk,
    COALESCE(dx.diagnosis_sk, -1L)                         AS diagnosis_sk,
    CASE WHEN c.status = 'DENIED' THEN COALESCE(dr.denial_reason_sk, -1L) ELSE -2L END
                                                           AS denial_reason_sk,
    COALESCE(s.status_sk, -1L)                             AS status_sk,
    CAST(date_format(c.service_date, 'yyyyMMdd') AS INT)   AS service_date_sk,
    CAST(date_format(c.submitted_date, 'yyyyMMdd') AS INT) AS submitted_date_sk,
    CASE WHEN c.status = 'PAID'
         THEN CAST(date_format(c.adjudicated_date, 'yyyyMMdd') AS INT) ELSE -2 END
                                                           AS paid_date_sk,
    c.status,
    c.total_charge                                         AS billed_amount,
    CAST(COALESCE(c.allowed_amount, 0) AS DECIMAL(12, 2))  AS allowed_amount,
    CAST(COALESCE(c.paid_amount, 0) AS DECIMAL(12, 2))     AS paid_amount,
    -- billed = paid + patient share + contractual write-off + denied + pending
    CAST(CASE WHEN c.status = 'PAID' THEN c.allowed_amount - c.paid_amount ELSE 0 END
         AS DECIMAL(12, 2))                                AS patient_responsibility_amount,
    CAST(CASE WHEN c.status = 'PAID' THEN c.total_charge - c.allowed_amount ELSE 0 END
         AS DECIMAL(12, 2))                                AS contractual_adjustment_amount,
    CAST(CASE WHEN c.status = 'DENIED' THEN c.total_charge ELSE 0 END AS DECIMAL(12, 2))
                                                           AS denied_amount,
    CAST(CASE WHEN c.status = 'PENDING' THEN c.total_charge ELSE 0 END AS DECIMAL(12, 2))
                                                           AS pending_amount,
    COALESCE(v1.status IN ('PAID', 'DENIED'), FALSE)       AS is_first_pass_adjudicated,
    COALESCE(v1.status = 'DENIED', FALSE)                  AS is_first_pass_denial,
    COALESCE(v1.status = 'PAID' AND c.claim_version = 1, FALSE) AS is_paid_without_correction,
    c.claim_version > 1                                    AS is_corrected,
    CASE WHEN c.status = 'PAID' THEN datediff(c.adjudicated_date, c.submitted_date) END
                                                           AS days_to_payment,
    c.paid_exceeds_allowed,
    c.has_newer_quarantined_version,
    c.service_month
FROM claim c
LEFT JOIN first_version v1
       ON v1.facility_code = c.facility_code AND v1.claim_number = c.claim_number
LEFT JOIN dim_facility f ON f.facility_code = c.facility_code
LEFT JOIN dim_payer p ON p.payer_id = c.payer_id
LEFT JOIN dim_provider pr ON pr.provider_id = c.provider_id
LEFT JOIN dim_patient pa ON pa.patient_id = c.patient_id
LEFT JOIN dim_diagnosis dx ON dx.diagnosis_code = c.diagnosis_code
LEFT JOIN dim_denial_reason dr
       ON dr.denial_reason_code = c.denial_reason_code
LEFT JOIN dim_claim_status s ON s.status = c.status
WHERE c.is_latest_version

-- name: fact_claim_line
-- Grain: one row per line of the claim version kept in fact_claim.
-- There is no line-level payment in the source, so none is invented.
SELECT fc.claim_sk, l.line_number, COALESCE(pc.procedure_sk, -1L) AS procedure_sk,
       fc.facility_sk, fc.payer_sk, fc.provider_sk, fc.patient_sk, fc.service_date_sk,
       l.units, l.charge_amount AS line_charge_amount, fc.service_month
FROM claim_line l
JOIN claim c
  ON c.facility_code = l.facility_code AND c.claim_number = l.claim_number
 AND c.claim_version = l.claim_version AND c.is_latest_version
JOIN fact_claim fc ON fc.claim_sk = xxhash64(l.facility_code, l.claim_number)
LEFT JOIN dim_procedure pc ON pc.procedure_code = l.procedure_code

-- name: fact_claim_event
-- Grain: one status change of any version. Events of quarantined claims are left out.
SELECT e.event_id, fc.claim_sk, e.claim_version, fc.facility_sk,
       COALESCE(s.status_sk, -1L) AS status_sk,
       CAST(date_format(e.event_time, 'yyyyMMdd') AS INT) AS event_date_sk,
       e.event_time
FROM claim_event e
JOIN fact_claim fc ON fc.claim_sk = xxhash64(e.facility_code, e.claim_number)
LEFT JOIN dim_claim_status s ON s.status = e.status
WHERE e.has_valid_claim

-- name: agg_revenue_cycle_monthly
-- Rates are stored as numerator and denominator so they can be re-aggregated correctly.
SELECT service_month, facility_sk, payer_sk,
       COUNT(*) AS claims,
       SUM(billed_amount) AS billed_amount,
       SUM(paid_amount) AS paid_amount,
       SUM(contractual_adjustment_amount) AS contractual_adjustment_amount,
       SUM(patient_responsibility_amount) AS patient_responsibility_amount,
       SUM(denied_amount) AS denied_amount,
       SUM(pending_amount) AS pending_amount,
       COUNT_IF(is_first_pass_adjudicated) AS first_pass_adjudicated,
       COUNT_IF(is_first_pass_denial) AS first_pass_denials
FROM fact_claim
GROUP BY service_month, facility_sk, payer_sk
