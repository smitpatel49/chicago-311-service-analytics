-- WA06 governed analytical views. Explicit snapshot_id; per-source batch clock.
CREATE VIEW cohort_ingest.outcome_metrics AS
SELECT snapshot_id,created_date::date AS created_day,sr_type,
 COALESCE(outcome_category,'Unknown') AS outcome_label,
 count(*) AS staged_rows,count(*) FILTER(WHERE operational_flag=1) AS operational_requests,
 count(*) FILTER(WHERE timing_eligible) AS timing_eligible_requests,
 count(*) FILTER(WHERE analytic_state='closed') AS closed_requests,
 count(*) FILTER(WHERE analytic_state='open') AS open_requests,
 count(*) FILTER(WHERE has_warning) AS warning_rows,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='closed') AS median_closed_days,
 percentile_cont(0.9) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='closed') AS p90_closed_days,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='open') AS median_open_age_days,
 percentile_cont(0.9) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='open') AS p90_open_age_days
FROM cohort_ingest.case_snapshot GROUP BY snapshot_id,created_date::date,sr_type,COALESCE(outcome_category,'Unknown');
CREATE VIEW cohort_ingest.monthly_volume AS
SELECT snapshot_id,date_trunc('month',created_date)::date AS created_month,sr_type,
 count(*) AS selected_source_rows,count(*) AS staged_rows,
 count(*) FILTER(WHERE operational_flag=1) AS operational_requests,
 count(*) FILTER(WHERE operational_flag=0) AS excluded_requests,
 count(*) FILTER(WHERE operational_flag IS NULL) AS unknown_operational_requests,
 count(*) FILTER(WHERE analytic_state='invalid') AS invalid_staged_rows,
 count(*) FILTER(WHERE timing_eligible) AS timing_eligible_requests,
 count(*) FILTER(WHERE analytic_state='open') AS selected_cohort_open,
 count(*) FILTER(WHERE timing_eligible AND outcome_category='administrative_completed') AS completed_closed_requests,
 count(*) FILTER(WHERE timing_eligible AND outcome_category='administrative_canceled') AS canceled_closed_requests,
 count(*) FILTER(WHERE has_warning) AS warning_rows
FROM cohort_ingest.case_snapshot GROUP BY snapshot_id,date_trunc('month',created_date)::date,sr_type;
CREATE VIEW cohort_ingest.open_age_bands AS
WITH banded AS (
 SELECT *,CASE WHEN elapsed_days<=7 THEN 1 WHEN elapsed_days<=30 THEN 2 WHEN elapsed_days<=90 THEN 3 ELSE 4 END AS band_order
 FROM cohort_ingest.case_snapshot WHERE analytic_state='open'
)
SELECT snapshot_id,created_date::date AS created_day,sr_type,band_order,
 CASE band_order WHEN 1 THEN '0_to_7_days' WHEN 2 THEN 'over_7_to_30_days' WHEN 3 THEN 'over_30_to_90_days' ELSE 'over_90_days' END AS age_band,
 count(*) AS open_requests,count(*) FILTER(WHERE has_warning) AS warning_rows
FROM banded GROUP BY snapshot_id,created_date::date,sr_type,band_order;
CREATE VIEW cohort_ingest.warning_snapshot AS
SELECT c.snapshot_id,c.selected_index,c.bundle,c.row_index,c.sr_number,c.created_date::date AS created_day,
 c.sr_type,c.status,c.outcome_category,c.operational_flag,c.analytic_state,w.code AS warning_code
FROM cohort_ingest.case_snapshot c JOIN cohort_ingest.warnings w USING(snapshot_id,bundle,row_index);
-- Duplicate denominator is the selected source cohort, not timing eligibility.
CREATE VIEW cohort_ingest.duplicate_profile AS
SELECT snapshot_id,created_date::date AS created_day,sr_type,count(*) AS selected_source_rows,
 count(*) FILTER(WHERE duplicate IS TRUE) AS source_duplicate_rows,
 count(*) FILTER(WHERE duplicate IS FALSE) AS source_nonduplicate_rows,
 count(*) FILTER(WHERE duplicate IS NULL) AS unknown_duplicate_rows,
 count(*) FILTER(WHERE duplicate IS TRUE)::numeric/NULLIF(count(*),0) AS source_duplicate_share
FROM cohort_ingest.requests GROUP BY snapshot_id,created_date::date,sr_type;
