-- WA06 isolated wider-cohort schema. No main/report snapshot pointer.
CREATE SCHEMA cohort_ingest;
CREATE TABLE cohort_ingest.identity (
 singleton BOOLEAN PRIMARY KEY CHECK(singleton),
 project TEXT NOT NULL CHECK(project='chicago-311-cohort-test'),
 version INTEGER NOT NULL CHECK(version=1), schema_sha256 TEXT NOT NULL
);
CREATE TABLE cohort_ingest.cohorts (
 snapshot_id TEXT PRIMARY KEY,
 manifest_sha256 TEXT NOT NULL UNIQUE,
 selected_sha256 TEXT NOT NULL,
 observation_identity_sha256 TEXT NOT NULL UNIQUE,
 source_manifest JSONB NOT NULL,
 review_config JSONB NOT NULL, review_sha256 TEXT NOT NULL,
 adapter_version TEXT NOT NULL CHECK(adapter_version='cohort-database-1'),
 loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- One immutable interval observation per selected collection input.
CREATE TABLE cohort_ingest.intervals (
 snapshot_id TEXT NOT NULL REFERENCES cohort_ingest.cohorts,
 bundle TEXT NOT NULL, manifest_sha256 TEXT NOT NULL, source_manifest JSONB NOT NULL,
 extraction_started_at_utc TIMESTAMPTZ NOT NULL,
 extraction_finished_at_utc TIMESTAMPTZ NOT NULL,
 as_of_local TIMESTAMP WITHOUT TIME ZONE NOT NULL,
 PRIMARY KEY(snapshot_id,bundle), UNIQUE(snapshot_id,manifest_sha256),
 CHECK(extraction_finished_at_utc>=extraction_started_at_utc)
);
-- Every acquired interval CSV data record; exact CSV bytes remain external.
CREATE TABLE cohort_ingest.raw_rows (
 snapshot_id TEXT NOT NULL, bundle TEXT NOT NULL, row_index INTEGER NOT NULL CHECK(row_index>=0),
 sr_number TEXT NOT NULL, wire_cells_utf8 BYTEA NOT NULL,
 PRIMARY KEY(snapshot_id,bundle,row_index),
 UNIQUE(snapshot_id,bundle,sr_number),
 FOREIGN KEY(snapshot_id,bundle) REFERENCES cohort_ingest.intervals
);
CREATE TABLE cohort_ingest.warnings (
 snapshot_id TEXT NOT NULL, bundle TEXT NOT NULL, row_index INTEGER NOT NULL, code TEXT NOT NULL,
 PRIMARY KEY(snapshot_id,bundle,row_index,code),
 FOREIGN KEY(snapshot_id,bundle,row_index) REFERENCES cohort_ingest.raw_rows
);
-- Selected version grain: one sr_number per cohort, with exact raw lineage.
CREATE TABLE cohort_ingest.requests (
 snapshot_id TEXT NOT NULL, selected_index INTEGER NOT NULL CHECK(selected_index>=0),
 bundle TEXT NOT NULL, row_index INTEGER NOT NULL,
 sr_number TEXT NOT NULL CHECK(length(btrim(sr_number))>0),
 sr_type TEXT, sr_short_code TEXT, owner_department TEXT, status TEXT, origin TEXT,
 created_date TIMESTAMP WITHOUT TIME ZONE, last_modified_date TIMESTAMP WITHOUT TIME ZONE,
 closed_date TIMESTAMP WITHOUT TIME ZONE, duplicate BOOLEAN, legacy_record BOOLEAN,
 parent_sr_number TEXT, community_area INTEGER,
 PRIMARY KEY(snapshot_id,sr_number), UNIQUE(snapshot_id,selected_index),
 UNIQUE(snapshot_id,bundle,row_index),
 FOREIGN KEY(snapshot_id,bundle,row_index) REFERENCES cohort_ingest.raw_rows
);
-- Selected-input audit grain, distinct from all acquired raw observations.
CREATE TABLE cohort_ingest.run_counts (
 snapshot_id TEXT NOT NULL REFERENCES cohort_ingest.cohorts,
 created_day_key TEXT NOT NULL, service_type_key TEXT NOT NULL,
 source_rows BIGINT NOT NULL, staged_rows BIGINT NOT NULL, rejected_rows BIGINT NOT NULL,
 PRIMARY KEY(snapshot_id,created_day_key,service_type_key),
 CHECK(source_rows>=0 AND staged_rows>=0 AND rejected_rows=0),
 CHECK(source_rows=staged_rows+rejected_rows)
);
CREATE VIEW cohort_ingest.case_snapshot AS
WITH warn AS (
 SELECT snapshot_id,bundle,row_index,array_agg(code ORDER BY code) AS warning_codes
 FROM cohort_ingest.warnings GROUP BY snapshot_id,bundle,row_index
), base AS (
 SELECT r.*,i.as_of_local,i.extraction_started_at_utc,i.extraction_finished_at_utc,
   COALESCE(w.warning_codes,ARRAY[]::text[]) AS warning_codes,
   ((c.review_config->'status_map'->r.status)->>'is_terminal')::boolean AS is_terminal,
   (c.review_config->'status_map'->r.status)->>'outcome_category' AS outcome_category,
   CASE WHEN duplicate IS TRUE OR legacy_record IS TRUE OR sr_type='311 INFORMATION ONLY CALL' THEN 0
        WHEN duplicate IS NULL OR legacy_record IS NULL OR sr_type IS NULL OR btrim(sr_type)='' THEN NULL
        ELSE 1 END AS operational_flag
 FROM cohort_ingest.requests r JOIN cohort_ingest.cohorts c USING(snapshot_id)
 JOIN cohort_ingest.intervals i USING(snapshot_id,bundle)
 LEFT JOIN warn w USING(snapshot_id,bundle,row_index)
), reasoned AS (
 SELECT *,CASE
   WHEN operational_flag=0 THEN 'operational_exclusion'
   WHEN operational_flag IS NULL THEN 'unknown_operational_inputs'
   WHEN created_date IS NULL THEN 'missing_created_date'
   WHEN is_terminal IS NULL THEN 'unmapped_status'
   WHEN created_date>as_of_local THEN 'future_creation'
   WHEN is_terminal AND closed_date IS NULL THEN 'terminal_without_closure'
   WHEN NOT is_terminal AND closed_date IS NOT NULL THEN 'nonterminal_with_closure'
   WHEN closed_date<created_date THEN 'closure_before_creation'
   WHEN closed_date>as_of_local THEN 'future_closure'
   WHEN last_modified_date<created_date THEN 'modification_before_creation'
   WHEN last_modified_date>as_of_local THEN 'future_modification'
   ELSE NULL END AS analytic_reason FROM base
), classified AS (
 SELECT *,CASE WHEN operational_flag=0 THEN 'excluded'
   WHEN analytic_reason IS NOT NULL THEN 'invalid'
   WHEN is_terminal THEN 'closed' ELSE 'open' END AS analytic_state FROM reasoned
)
SELECT *,CASE WHEN analytic_state='closed' THEN EXTRACT(EPOCH FROM(closed_date-created_date))/86400.0
              WHEN analytic_state='open' THEN EXTRACT(EPOCH FROM(as_of_local-created_date))/86400.0
              ELSE NULL END AS elapsed_days,
 analytic_state IN ('open','closed') AS timing_eligible,
 FALSE AS demo_threshold_eligible, NULL::boolean AS demo_threshold_breached,
 cardinality(warning_codes)>0 AS has_warning
FROM classified;
CREATE VIEW cohort_ingest.cohort_summary AS
SELECT snapshot_id,count(*) AS staged_rows,
 count(*) FILTER(WHERE operational_flag=1) AS operational_requests,
 count(*) FILTER(WHERE operational_flag=0) AS excluded_requests,
 count(*) FILTER(WHERE operational_flag IS NULL) AS unknown_operational_requests,
 count(*) FILTER(WHERE analytic_state='invalid') AS invalid_staged_rows,
 count(*) FILTER(WHERE timing_eligible) AS timing_eligible_requests,
 count(*) FILTER(WHERE timing_eligible AND outcome_category='administrative_completed') AS completed_closed_requests,
 count(*) FILTER(WHERE timing_eligible AND outcome_category='administrative_canceled') AS canceled_closed_requests,
 count(*) FILTER(WHERE analytic_state='open') AS selected_cohort_open,
 count(*) FILTER(WHERE has_warning) AS warning_rows,
 sum(cardinality(warning_codes)) AS warning_entries,
 count(*) FILTER(WHERE analytic_state='invalid')::numeric/NULLIF(count(*),0) AS quality_exception_share,
 count(*) FILTER(WHERE demo_threshold_eligible) AS threshold_eligible_requests,
 NULL::numeric AS demo_breach_rate
FROM cohort_ingest.case_snapshot GROUP BY snapshot_id;
-- Shared filter keys; warnings are aggregated before joining to prevent fanout.
CREATE VIEW cohort_ingest.filter_counts AS
SELECT a.snapshot_id,a.created_day_key,a.service_type_key,a.source_rows,a.staged_rows,a.rejected_rows,
 count(c.sr_number) AS case_rows,
 count(*) FILTER(WHERE c.operational_flag=1) AS operational_requests,
 count(*) FILTER(WHERE c.timing_eligible) AS timing_eligible_requests,
 count(*) FILTER(WHERE c.timing_eligible AND c.outcome_category='administrative_completed') AS completed_closed_requests,
 count(*) FILTER(WHERE c.timing_eligible AND c.outcome_category='administrative_canceled') AS canceled_closed_requests,
 count(*) FILTER(WHERE c.analytic_state='open') AS selected_cohort_open,
 count(*) FILTER(WHERE c.analytic_state='invalid') AS invalid_staged_rows,
 count(*) FILTER(WHERE c.has_warning) AS warning_rows,
 (a.rejected_rows+count(*) FILTER(WHERE c.analytic_state='invalid'))::numeric/NULLIF(a.source_rows,0) AS quality_exception_share
FROM cohort_ingest.run_counts a LEFT JOIN cohort_ingest.case_snapshot c
 ON c.snapshot_id=a.snapshot_id AND COALESCE(c.created_date::date::text,'Unknown')=a.created_day_key
 AND CASE WHEN c.sr_type IS NULL OR btrim(c.sr_type)='' THEN 'Unknown' ELSE 'known:'||c.sr_type END=a.service_type_key
GROUP BY a.snapshot_id,a.created_day_key,a.service_type_key,a.source_rows,a.staged_rows,a.rejected_rows;
CREATE VIEW cohort_ingest.outcome_summary AS
SELECT snapshot_id,sr_type,COALESCE(outcome_category,'Unknown') AS outcome_category,
 count(*) AS staged_rows,count(*) FILTER(WHERE operational_flag=1) AS operational_requests,
 count(*) FILTER(WHERE timing_eligible) AS timing_eligible_requests,
 count(*) FILTER(WHERE has_warning) AS warning_rows
FROM cohort_ingest.case_snapshot GROUP BY snapshot_id,sr_type,COALESCE(outcome_category,'Unknown');
CREATE VIEW cohort_ingest.quality_exceptions AS
SELECT * FROM cohort_ingest.case_snapshot WHERE has_warning OR analytic_state='invalid' OR operational_flag IS NULL;
