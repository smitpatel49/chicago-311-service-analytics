-- Implement contracts first. Required config/staging/audit fixture DDL is in 00.
-- ONE latest-state extract; do not backdate or infer historical events.
DO $$ BEGIN
 IF (SELECT COUNT(*) FROM cfg.snapshot)<>1 THEN
  RAISE EXCEPTION 'Exactly one observation configuration is required'; END IF;
END $$;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE OR REPLACE VIEW mart.case_snapshot AS
WITH operational AS (
 SELECT r.*,s.snapshot_id,s.as_of_local,m.is_terminal,p.target_days,
 r.created_date::date AS created_day,
 CASE WHEN r.duplicate IS TRUE OR r.legacy_record IS TRUE
           OR r.sr_type='311 INFORMATION ONLY CALL' THEN 0
      WHEN r.duplicate IS NULL OR r.legacy_record IS NULL OR r.sr_type IS NULL THEN NULL
      ELSE 1 END AS operational_flag
 FROM stg.requests r
 LEFT JOIN cfg.status_map m USING(status)
 LEFT JOIN cfg.demo_policy p USING(sr_type)
 CROSS JOIN cfg.snapshot s
), evaluated AS (
 SELECT *,CASE WHEN operational_flag=0 THEN 'excluded'
  WHEN operational_flag IS NULL OR created_date IS NULL OR is_terminal IS NULL
       OR as_of_local IS NULL THEN 'invalid'
  WHEN created_date>as_of_local THEN 'invalid'
  WHEN is_terminal AND closed_date IS NULL THEN 'invalid'
  WHEN NOT is_terminal AND closed_date IS NOT NULL THEN 'invalid'
  WHEN closed_date<created_date OR closed_date>as_of_local THEN 'invalid'
  WHEN is_terminal THEN 'closed' ELSE 'open' END AS analytic_state
 FROM operational
), durations AS (
 SELECT *,CASE WHEN analytic_state='closed' THEN EXTRACT(EPOCH FROM(closed_date-created_date))/86400.0
  WHEN analytic_state='open' THEN EXTRACT(EPOCH FROM(as_of_local-created_date))/86400.0
  ELSE NULL END AS elapsed_days FROM evaluated
)
SELECT *,CASE WHEN analytic_state IN ('closed','open') AND target_days IS NOT NULL
 THEN elapsed_days>target_days ELSE NULL END AS demo_threshold_breached
FROM durations;

SELECT sr_type,COUNT(*) AS staged_rows,
 COUNT(*) FILTER(WHERE operational_flag=1) AS operational_requests,
 COUNT(*) FILTER(WHERE analytic_state IN ('open','closed')) AS timing_eligible_requests,
 COUNT(*) FILTER(WHERE analytic_state='open') AS selected_cohort_open,
 COUNT(*) FILTER(WHERE analytic_state='invalid') AS invalid_staged_rows
FROM mart.case_snapshot GROUP BY sr_type;
