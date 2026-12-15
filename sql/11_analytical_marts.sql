-- Actual marts. One CURRENT observation; no source/staging/config/audit writes.
CREATE SCHEMA IF NOT EXISTS mart;

-- Grain: one request ID within the configured current observation.
CREATE OR REPLACE VIEW mart.case_snapshot AS
WITH base AS (
 SELECT r.*,s.as_of_local,o.analysis_timezone,
   o.review_config->>'review_version' AS review_version,
   ((o.review_config->'status_map'->r.status)->>'is_terminal')::boolean AS is_terminal,
   (o.review_config->'status_map'->r.status)->>'outcome_category' AS outcome_category,
   p.target_days,r.created_date::date AS created_day,
   COALESCE(w.warning_codes,ARRAY[]::text[]) AS warning_codes,
   COALESCE(w.warning_count,0)::integer AS warning_count,
   CASE WHEN r.duplicate IS TRUE OR r.legacy_record IS TRUE
             OR r.sr_type='311 INFORMATION ONLY CALL' THEN 0
        WHEN r.duplicate IS NULL OR r.legacy_record IS NULL
             OR r.sr_type IS NULL OR btrim(r.sr_type)='' THEN NULL
        ELSE 1 END AS operational_flag,
   CASE WHEN r.duplicate IS TRUE THEN 'source_duplicate'
        WHEN r.legacy_record IS TRUE THEN 'legacy_record'
        WHEN r.sr_type='311 INFORMATION ONLY CALL' THEN 'information_only'
        WHEN r.duplicate IS NULL OR r.legacy_record IS NULL
             OR r.sr_type IS NULL OR btrim(r.sr_type)='' THEN 'unknown_operational_inputs'
        ELSE NULL END AS operational_reason
 FROM stg.requests r JOIN cfg.snapshot s USING(snapshot_id)
 JOIN cfg.observations o USING(snapshot_id)
 LEFT JOIN cfg.demo_policy p USING(sr_type)
 LEFT JOIN (
   SELECT snapshot_id,row_index,array_agg(warning_code ORDER BY warning_code) AS warning_codes,
          count(*) AS warning_count FROM audit.row_warnings GROUP BY snapshot_id,row_index
 ) w USING(snapshot_id,row_index)
), reasons AS (
 SELECT *,CASE
  WHEN operational_flag=0 THEN 'operational_exclusion'
  WHEN operational_flag IS NULL THEN 'unknown_operational_inputs'
  WHEN created_date IS NULL THEN 'missing_created_date'
  WHEN is_terminal IS NULL THEN 'unmapped_status'
  WHEN as_of_local IS NULL THEN 'missing_observation_clock'
  WHEN created_date>as_of_local THEN 'future_creation'
  WHEN is_terminal AND closed_date IS NULL THEN 'terminal_without_closure'
  WHEN NOT is_terminal AND closed_date IS NOT NULL THEN 'nonterminal_with_closure'
  WHEN closed_date<created_date THEN 'closure_before_creation'
  WHEN closed_date>as_of_local THEN 'future_closure'
  WHEN last_modified_date<created_date THEN 'modification_before_creation'
  WHEN last_modified_date>as_of_local THEN 'future_modification'
  ELSE NULL END AS analytic_reason
 FROM base
), classified AS (
 SELECT *,CASE WHEN operational_flag=0 THEN 'excluded'
    WHEN analytic_reason IS NOT NULL THEN 'invalid'
    WHEN is_terminal THEN 'closed' ELSE 'open' END AS analytic_state FROM reasons
), durations AS (
 SELECT *,CASE WHEN analytic_state='closed'
     THEN EXTRACT(EPOCH FROM(closed_date-created_date))/86400.0
   WHEN analytic_state='open' THEN EXTRACT(EPOCH FROM(as_of_local-created_date))/86400.0
   ELSE NULL END AS elapsed_days FROM classified
)
SELECT *,COALESCE(created_day::text,'Unknown') AS created_day_key,
 COALESCE(sr_type,'Unknown') AS service_type_label,
 COALESCE(outcome_category,'Unknown') AS outcome_label,
 COALESCE(community_area::text,'Unknown') AS community_area_key,
 warning_count>0 AS has_warning,
 'modified_before_closed'=ANY(warning_codes) AS has_modification_before_closure_warning,
 analytic_state IN ('open','closed') AS timing_eligible,
 analytic_state IN ('open','closed') AND target_days IS NOT NULL AS demo_threshold_eligible,
 CASE WHEN analytic_state IN ('open','closed') AND target_days IS NOT NULL
      THEN elapsed_days>target_days ELSE NULL END AS demo_threshold_breached
FROM durations;

-- Grain: one current observation x source-audit creation day x exact service type.
CREATE OR REPLACE VIEW mart.audit_snapshot AS
 SELECT a.*,a.cohort_date AS created_day,COALESCE(a.cohort_date::text,'Unknown') AS created_day_key
 FROM audit.run_counts a JOIN cfg.snapshot s USING(snapshot_id);

-- Grain: one current raw row, independently of staging eligibility.
-- Bucket by a validated ISO creation-date prefix. Unavailable dates stay NULL.
CREATE OR REPLACE VIEW mart.raw_snapshot AS
 SELECT r.snapshot_id,r.row_index,
  CASE WHEN jsonb_typeof(r.source_record->'created_date')='string'
    AND r.source_record->>'created_date' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T'
    AND pg_input_is_valid(left(r.source_record->>'created_date',10),'date')
    THEN left(r.source_record->>'created_date',10)::date ELSE NULL END AS created_day,
  CASE WHEN jsonb_typeof(r.source_record->'sr_type')='string'
       THEN r.source_record->>'sr_type' ELSE NULL END AS sr_type,
  CASE WHEN r.source_record->'duplicate'='true'::jsonb THEN 'true'
       WHEN r.source_record->'duplicate'='false'::jsonb THEN 'false'
       WHEN r.source_record->'duplicate' IS NULL OR r.source_record->'duplicate'='null'::jsonb
         THEN 'unknown' ELSE 'invalid_type' END AS duplicate_class
 FROM raw.requests r JOIN cfg.snapshot s USING(snapshot_id);

-- Grain: one current snapshot x creation day x exact service type.
-- Build a union of keys, so missing audit/fact buckets cannot silently disappear.
CREATE OR REPLACE VIEW mart.cohort_metrics AS
WITH c AS (
 SELECT snapshot_id,created_day,sr_type,count(*) AS staged_rows,
  count(*) FILTER(WHERE operational_flag=1) AS operational_requests,
  count(*) FILTER(WHERE operational_flag=0) AS excluded_requests,
  count(*) FILTER(WHERE operational_flag IS NULL) AS unknown_operational_requests,
  count(*) FILTER(WHERE timing_eligible) AS timing_eligible_requests,
  count(*) FILTER(WHERE analytic_state='invalid') AS invalid_staged_rows,
  count(*) FILTER(WHERE analytic_state='open') AS selected_cohort_open,
  count(*) FILTER(WHERE analytic_state='closed' AND outcome_category='administrative_completed') AS completed_closed_requests,
  count(*) FILTER(WHERE analytic_state='closed' AND outcome_category='administrative_canceled') AS canceled_closed_requests,
  count(*) FILTER(WHERE has_warning) AS warning_rows,
  sum(warning_count) AS warning_entries,
  count(*) FILTER(WHERE analytic_state='open' AND demo_threshold_eligible) AS open_threshold_eligible,
  count(*) FILTER(WHERE analytic_state='closed' AND demo_threshold_eligible) AS closed_threshold_eligible,
  count(*) FILTER(WHERE analytic_state='open' AND demo_threshold_breached IS TRUE) AS open_demo_breaches,
  count(*) FILTER(WHERE analytic_state='closed' AND demo_threshold_breached IS TRUE) AS closed_demo_breaches,
  count(*) FILTER(WHERE timing_eligible AND target_days IS NULL) AS timing_rows_without_target
 FROM mart.case_snapshot GROUP BY snapshot_id,created_day,sr_type
), a AS (
 SELECT snapshot_id,created_day,sr_type,sum(source_rows)::bigint AS raw_source_rows,
   sum(staged_rows)::bigint AS audit_staged_rows,sum(rejected_rows)::bigint AS source_rejected_rows
 FROM mart.audit_snapshot GROUP BY snapshot_id,created_day,sr_type
), r AS (
 SELECT snapshot_id,created_day,sr_type,count(*) AS raw_profile_rows,
   count(*) FILTER(WHERE duplicate_class='true') AS source_duplicate_rows,
   count(*) FILTER(WHERE duplicate_class='false') AS source_nonduplicate_rows,
   count(*) FILTER(WHERE duplicate_class='unknown') AS unknown_duplicate_rows,
   count(*) FILTER(WHERE duplicate_class='invalid_type') AS invalid_duplicate_type_rows
 FROM mart.raw_snapshot GROUP BY snapshot_id,created_day,sr_type
), keys AS (
 SELECT snapshot_id,created_day,sr_type FROM c UNION
 SELECT snapshot_id,created_day,sr_type FROM a UNION
 SELECT snapshot_id,created_day,sr_type FROM r
)
SELECT k.snapshot_id,k.created_day,k.sr_type,
 COALESCE(k.created_day::text,'Unknown') AS created_day_key,
 COALESCE(k.sr_type,'Unknown') AS service_type_label,
 a.raw_source_rows,a.audit_staged_rows,a.source_rejected_rows,
 COALESCE(r.raw_profile_rows,0) AS raw_profile_rows,COALESCE(c.staged_rows,0) AS staged_rows,
 COALESCE(c.operational_requests,0) AS operational_requests,
 COALESCE(c.excluded_requests,0) AS excluded_requests,
 COALESCE(c.unknown_operational_requests,0) AS unknown_operational_requests,
 COALESCE(c.timing_eligible_requests,0) AS timing_eligible_requests,
 COALESCE(c.invalid_staged_rows,0) AS invalid_staged_rows,
 COALESCE(c.selected_cohort_open,0) AS selected_cohort_open,
 COALESCE(c.completed_closed_requests,0) AS completed_closed_requests,
 COALESCE(c.canceled_closed_requests,0) AS canceled_closed_requests,
 COALESCE(c.warning_rows,0) AS warning_rows,COALESCE(c.warning_entries,0) AS warning_entries,
 COALESCE(r.source_duplicate_rows,0) AS source_duplicate_rows,
 COALESCE(r.source_nonduplicate_rows,0) AS source_nonduplicate_rows,
 COALESCE(r.unknown_duplicate_rows,0) AS unknown_duplicate_rows,
 COALESCE(r.invalid_duplicate_type_rows,0) AS invalid_duplicate_type_rows,
 COALESCE(c.open_threshold_eligible,0) AS open_threshold_eligible,
 COALESCE(c.closed_threshold_eligible,0) AS closed_threshold_eligible,
 COALESCE(c.open_demo_breaches,0) AS open_demo_breaches,
 COALESCE(c.closed_demo_breaches,0) AS closed_demo_breaches,
 COALESCE(c.timing_rows_without_target,0) AS timing_rows_without_target,
 (a.source_rejected_rows+COALESCE(c.invalid_staged_rows,0))::numeric/NULLIF(a.raw_source_rows,0) AS quality_exception_share,
 COALESCE(r.source_duplicate_rows,0)::numeric/NULLIF(a.raw_source_rows,0) AS source_duplicate_share,
 COALESCE(c.open_demo_breaches,0)::numeric/NULLIF(c.open_threshold_eligible,0) AS open_demo_breach_rate,
 COALESCE(c.closed_demo_breaches,0)::numeric/NULLIF(c.closed_threshold_eligible,0) AS closed_demo_breach_rate,
 COALESCE(a.raw_source_rows=COALESCE(r.raw_profile_rows,0)
      AND a.audit_staged_rows=COALESCE(c.staged_rows,0)
      AND a.raw_source_rows=COALESCE(c.staged_rows,0)+a.source_rejected_rows,FALSE) AS count_reconciliation_pass
FROM keys k
LEFT JOIN c ON c.snapshot_id=k.snapshot_id AND c.created_day IS NOT DISTINCT FROM k.created_day AND c.sr_type IS NOT DISTINCT FROM k.sr_type
LEFT JOIN a ON a.snapshot_id=k.snapshot_id AND a.created_day IS NOT DISTINCT FROM k.created_day AND a.sr_type IS NOT DISTINCT FROM k.sr_type
LEFT JOIN r ON r.snapshot_id=k.snapshot_id AND r.created_day IS NOT DISTINCT FROM k.created_day AND r.sr_type IS NOT DISTINCT FROM k.sr_type;

-- Grain: snapshot x creation day x exact service type x administrative outcome.
-- Percentiles use continuous interpolation; canceled/completed are NEVER pooled.
CREATE OR REPLACE VIEW mart.outcome_metrics AS
 SELECT snapshot_id,created_day,sr_type,outcome_label,
 count(*) AS staged_rows,count(*) FILTER(WHERE operational_flag=1) AS operational_requests,
 count(*) FILTER(WHERE timing_eligible) AS timing_eligible_requests,
 count(*) FILTER(WHERE analytic_state='closed') AS closed_requests,
 count(*) FILTER(WHERE analytic_state='open') AS open_requests,
 count(*) FILTER(WHERE has_warning) AS warning_rows,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='closed') AS median_closed_days,
 percentile_cont(0.9) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='closed') AS p90_closed_days,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='open') AS median_open_age_days,
 percentile_cont(0.9) WITHIN GROUP(ORDER BY elapsed_days::double precision) FILTER(WHERE analytic_state='open') AS p90_open_age_days
 FROM mart.case_snapshot GROUP BY snapshot_id,created_day,sr_type,outcome_label;

-- Grain: one original warning code per source row within current observation.
CREATE OR REPLACE VIEW mart.warning_snapshot AS
 SELECT c.snapshot_id,c.row_index,c.sr_number,c.created_day,c.sr_type,c.status,
        c.outcome_category,c.operational_flag,c.analytic_state,w.warning_code
 FROM mart.case_snapshot c JOIN audit.row_warnings w USING(snapshot_id,row_index);

-- Grain: current snapshot x creation month x exact service type.
-- A smoke day remains a partial-month cohort; this is not full-month demand.
CREATE OR REPLACE VIEW mart.monthly_volume AS
 SELECT snapshot_id,date_trunc('month',created_day)::date AS created_month,sr_type,
 CASE WHEN bool_and(raw_source_rows IS NOT NULL) THEN sum(raw_source_rows) ELSE NULL END AS raw_source_rows,
 sum(staged_rows) AS staged_rows,sum(operational_requests) AS operational_requests,
 sum(timing_eligible_requests) AS timing_eligible_requests,
 sum(selected_cohort_open) AS selected_cohort_open,
 sum(completed_closed_requests) AS completed_closed_requests,
 sum(canceled_closed_requests) AS canceled_closed_requests,
 sum(excluded_requests) AS excluded_requests,sum(invalid_staged_rows) AS invalid_staged_rows,
 sum(warning_rows) AS warning_rows,bool_and(count_reconciliation_pass) AS count_reconciliation_pass
 FROM mart.cohort_metrics GROUP BY snapshot_id,date_trunc('month',created_day)::date,sr_type;

-- Grain: snapshot x creation day x type x descriptive open-age band.
-- Boundaries describe nominal calendar days, NOT City SLAs or demo targets.
CREATE OR REPLACE VIEW mart.open_age_bands AS
WITH banded AS (
 SELECT *,CASE WHEN elapsed_days<=7 THEN 1 WHEN elapsed_days<=30 THEN 2
               WHEN elapsed_days<=90 THEN 3 ELSE 4 END AS band_order
 FROM mart.case_snapshot WHERE analytic_state='open'
)
SELECT snapshot_id,created_day,sr_type,band_order,
 CASE band_order WHEN 1 THEN '0_to_7_days' WHEN 2 THEN 'over_7_to_30_days'
                 WHEN 3 THEN 'over_30_to_90_days' ELSE 'over_90_days' END AS age_band,
 count(*) AS open_requests,count(*) FILTER(WHERE has_warning) AS warning_rows
FROM banded GROUP BY snapshot_id,created_day,sr_type,band_order;
