-- Example Spark SQL over the Silver tables. Run with: python -m mednova.pipeline.query
-- These explore Silver. The reporting model (Gold) is built in the next milestone.

-- name: billed_by_facility
-- Aggregation with a window over the grouped result to get each facility's share.
SELECT c.facility_code,
       f.facility_name,
       COUNT(*)                                                       AS claims,
       SUM(c.total_charge)                                            AS billed,
       ROUND(100 * SUM(c.total_charge) / SUM(SUM(c.total_charge)) OVER (), 1) AS pct_of_billed
FROM claim c
JOIN facilities f ON f.facility_code = c.facility_code
WHERE c.is_latest_version
GROUP BY c.facility_code, f.facility_name
ORDER BY billed DESC;

-- name: first_pass_denial_rate_by_payer
-- Version 1 only, and only claims that have a decision.
SELECT p.payer_name,
       COUNT_IF(c.status = 'DENIED')                       AS denied,
       COUNT(*)                                            AS adjudicated,
       ROUND(100 * COUNT_IF(c.status = 'DENIED') / COUNT(*), 2) AS denial_rate_pct
FROM claim c
JOIN payers p ON p.payer_id = c.payer_id
WHERE c.claim_version = 1
  AND c.status <> 'PENDING'
GROUP BY p.payer_name
ORDER BY denial_rate_pct DESC;

-- name: charge_change_between_versions
-- LAG looks at the previous version of the same claim.
SELECT facility_code, claim_number, claim_version, total_charge,
       total_charge - previous_charge AS change
FROM (
    SELECT *,
           LAG(total_charge) OVER (PARTITION BY facility_code, claim_number
                                   ORDER BY claim_version) AS previous_charge
    FROM claim
)
WHERE previous_charge IS NOT NULL
ORDER BY change DESC, claim_number;

-- name: days_to_decision
-- Conditional aggregation turns event rows into columns.
WITH milestones AS (
    SELECT facility_code, claim_number, claim_version,
           MIN(CASE WHEN status = 'SUBMITTED' THEN event_time END)        AS submitted,
           MIN(CASE WHEN status IN ('PAID', 'DENIED') THEN event_time END) AS decided
    FROM claim_event
    WHERE has_valid_claim
    GROUP BY facility_code, claim_number, claim_version
)
SELECT facility_code,
       COUNT(decided)                                  AS decided_claims,
       ROUND(AVG(DATEDIFF(decided, submitted)), 2)     AS avg_days
FROM milestones
WHERE decided IS NOT NULL
GROUP BY facility_code
ORDER BY facility_code;

-- name: quarantine_by_reason
-- A record can break several rules, so explode the array before counting.
SELECT dataset, reason_code, COUNT(*) AS records
FROM quarantine_record
LATERAL VIEW explode(reason_codes) r AS reason_code
GROUP BY dataset, reason_code
ORDER BY dataset, reason_code;
