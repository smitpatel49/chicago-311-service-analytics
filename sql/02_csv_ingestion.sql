-- WA04 isolated CSV integration schema. No main schemas or snapshot pointer.
CREATE SCHEMA csv_ingest;
CREATE TABLE csv_ingest.identity (
 singleton BOOLEAN PRIMARY KEY CHECK(singleton),
 project TEXT NOT NULL CHECK(project='chicago-311-csv-test'),
 version INTEGER NOT NULL CHECK(version=1), schema_sha256 TEXT NOT NULL
);
CREATE TABLE csv_ingest.observations (
 snapshot_id TEXT PRIMARY KEY,
 manifest_sha256 TEXT NOT NULL UNIQUE,
 source_sha256 TEXT NOT NULL,
 source_format TEXT NOT NULL,
 source_manifest JSONB NOT NULL,
 review_sha256 TEXT NOT NULL, review_config JSONB NOT NULL,
 adapter_version TEXT NOT NULL CHECK(adapter_version='csv-database-1'),
 extraction_started_at_utc TIMESTAMPTZ NOT NULL,
 extraction_finished_at_utc TIMESTAMPTZ NOT NULL,
 as_of_local TIMESTAMP WITHOUT TIME ZONE NOT NULL,
 cohort_start DATE NOT NULL, cohort_end DATE NOT NULL,
 service_type TEXT NOT NULL,
 loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 CHECK(extraction_finished_at_utc>=extraction_started_at_utc),
 CHECK(cohort_end>cohort_start),
 UNIQUE(source_format,source_sha256,extraction_started_at_utc,extraction_finished_at_utc)
);
CREATE TABLE csv_ingest.raw_rows (
 snapshot_id TEXT NOT NULL REFERENCES csv_ingest.observations,
 row_index INTEGER NOT NULL CHECK(row_index>=0),
 wire_cells_utf8 BYTEA NOT NULL,
 created_day_key TEXT NOT NULL, service_type_key TEXT NOT NULL,
 PRIMARY KEY(snapshot_id,row_index)
);
CREATE TABLE csv_ingest.requests (
 snapshot_id TEXT NOT NULL, row_index INTEGER NOT NULL,
 sr_number TEXT NOT NULL CHECK(length(btrim(sr_number))>0),
 sr_type TEXT, sr_short_code TEXT, owner_department TEXT, status TEXT, origin TEXT,
 created_date TIMESTAMP WITHOUT TIME ZONE,
 last_modified_date TIMESTAMP WITHOUT TIME ZONE,
 closed_date TIMESTAMP WITHOUT TIME ZONE,
 duplicate BOOLEAN, legacy_record BOOLEAN, parent_sr_number TEXT, community_area INTEGER,
 PRIMARY KEY(snapshot_id,sr_number), UNIQUE(snapshot_id,row_index),
 FOREIGN KEY(snapshot_id,row_index) REFERENCES csv_ingest.raw_rows
);
CREATE TABLE csv_ingest.rejects (
 snapshot_id TEXT NOT NULL, row_index INTEGER NOT NULL,
 reasons TEXT[] NOT NULL CHECK(cardinality(reasons)>0),
 PRIMARY KEY(snapshot_id,row_index),
 FOREIGN KEY(snapshot_id,row_index) REFERENCES csv_ingest.raw_rows
);
CREATE TABLE csv_ingest.warnings (
 snapshot_id TEXT NOT NULL, row_index INTEGER NOT NULL, code TEXT NOT NULL,
 PRIMARY KEY(snapshot_id,row_index,code),
 FOREIGN KEY(snapshot_id,row_index) REFERENCES csv_ingest.raw_rows
);
CREATE TABLE csv_ingest.run_counts (
 snapshot_id TEXT NOT NULL REFERENCES csv_ingest.observations,
 created_day_key TEXT NOT NULL, service_type_key TEXT NOT NULL,
 source_rows BIGINT NOT NULL, staged_rows BIGINT NOT NULL, rejected_rows BIGINT NOT NULL,
 PRIMARY KEY(snapshot_id,created_day_key,service_type_key),
 CHECK(source_rows>=0 AND staged_rows>=0 AND rejected_rows>=0),
 CHECK(source_rows=staged_rows+rejected_rows)
);
-- Independent SQL classification, one staged row per observation. No targets.
CREATE VIEW csv_ingest.case_check AS
WITH base AS (
 SELECT r.*,o.as_of_local,
   ((o.review_config->'status_map'->r.status)->>'is_terminal')::boolean AS is_terminal,
   (o.review_config->'status_map'->r.status)->>'outcome_category' AS outcome_category,
   CASE WHEN duplicate IS TRUE OR legacy_record IS TRUE OR sr_type='311 INFORMATION ONLY CALL' THEN 0
        WHEN duplicate IS NULL OR legacy_record IS NULL OR sr_type IS NULL OR btrim(sr_type)='' THEN NULL
        ELSE 1 END AS operational_flag
 FROM csv_ingest.requests r JOIN csv_ingest.observations o USING(snapshot_id)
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
 FALSE AS demo_threshold_eligible, NULL::boolean AS demo_threshold_breached
FROM classified;
