-- Business analytics over the Gold star schema.
-- Run with: python -m mednova.pipeline.gold --queries

-- name: kpi_summary
SELECT COUNT(*)                                                   AS claims,
       SUM(billed_amount)                                         AS billed,
       SUM(paid_amount)                                           AS paid,
       ROUND(COUNT_IF(is_first_pass_denial)
             / NULLIF(COUNT_IF(is_first_pass_adjudicated), 0), 4) AS first_pass_denial_rate,
       ROUND(COUNT_IF(is_paid_without_correction)
             / NULLIF(COUNT_IF(is_first_pass_adjudicated), 0), 4) AS paid_without_correction_rate,
       ROUND(SUM(paid_amount)
             / NULLIF(SUM(billed_amount - contractual_adjustment_amount
                          - denied_amount - pending_amount), 0), 4) AS net_collection_ratio,
       ROUND(AVG(days_to_payment), 2)                             AS avg_days_to_payment
FROM fact_claim

-- name: denial_rate_by_facility
SELECT f.facility_code, f.facility_name, COUNT(*) AS claims, SUM(c.billed_amount) AS billed,
       SUM(c.paid_amount) AS paid,
       ROUND(COUNT_IF(c.is_first_pass_denial)
             / NULLIF(COUNT_IF(c.is_first_pass_adjudicated), 0), 4) AS first_pass_denial_rate
FROM fact_claim c
JOIN dim_facility f USING (facility_sk)
GROUP BY f.facility_code, f.facility_name
ORDER BY f.facility_code

-- name: payer_ranking
-- A window over grouped results ranks payers by denial rate.
SELECT payer_name, claims, first_pass_denial_rate,
       RANK() OVER (ORDER BY first_pass_denial_rate DESC) AS denial_rank
FROM (
    SELECT p.payer_name, COUNT(*) AS claims,
           ROUND(COUNT_IF(c.is_first_pass_denial)
                 / NULLIF(COUNT_IF(c.is_first_pass_adjudicated), 0), 4) AS first_pass_denial_rate
    FROM fact_claim c
    JOIN dim_payer p USING (payer_sk)
    GROUP BY p.payer_name
)
ORDER BY denial_rank, payer_name

-- name: denial_reasons
SELECT r.denial_reason_code, r.description, COUNT(*) AS claims, SUM(c.denied_amount) AS denied
FROM fact_claim c
JOIN dim_denial_reason r USING (denial_reason_sk)
WHERE c.status = 'DENIED'
GROUP BY r.denial_reason_code, r.description
ORDER BY denied DESC, r.denial_reason_code

-- name: monthly_trend
-- Running total with a window frame.
SELECT service_month, claims, billed, paid, first_pass_denial_rate,
       SUM(billed) OVER (ORDER BY service_month) AS running_billed
FROM (
    SELECT service_month, SUM(claims) AS claims, SUM(billed_amount) AS billed,
           SUM(paid_amount) AS paid,
           ROUND(SUM(first_pass_denials) / NULLIF(SUM(first_pass_adjudicated), 0), 4)
               AS first_pass_denial_rate
    FROM agg_revenue_cycle_monthly
    GROUP BY service_month
)
ORDER BY service_month

-- name: accounts_receivable
-- Simplified days in A/R: open (pending) charges over average daily charges.
SELECT SUM(c.pending_amount) AS open_receivables,
       ROUND(SUM(c.pending_amount)
             / NULLIF(SUM(c.billed_amount) / COUNT(DISTINCT c.service_date_sk), 0), 2)
           AS days_in_ar
FROM fact_claim c

-- name: top_procedures
SELECT p.procedure_code, SUM(l.units) AS units, SUM(l.line_charge_amount) AS billed
FROM fact_claim_line l
JOIN dim_procedure p USING (procedure_sk)
GROUP BY p.procedure_code
ORDER BY billed DESC, p.procedure_code
LIMIT 10
