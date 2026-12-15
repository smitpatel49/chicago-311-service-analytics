-- Actual ingestion schema. Separate from the unexecuted synthetic mart examples.
-- raw.requests: one original parsed JSON object per exported row and observation.
-- stg.requests: one typed request ID per observation. Source dates remain floating.
-- audit.run_counts: one observation x creation day x service-type bucket.
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS cfg;
CREATE TABLE IF NOT EXISTS audit.project_identity (
 singleton BOOLEAN PRIMARY KEY CHECK(singleton),
 project_name TEXT NOT NULL CHECK(project_name='chicago-311'),
 schema_version INTEGER NOT NULL CHECK(schema_version=1)
);
CREATE TABLE IF NOT EXISTS cfg.observations (
 snapshot_id TEXT PRIMARY KEY,
 raw_manifest_sha256 TEXT NOT NULL UNIQUE CHECK(length(raw_manifest_sha256)=64),
 requests_sha256 TEXT NOT NULL CHECK(length(requests_sha256)=64),
 review_sha256 TEXT NOT NULL CHECK(length(review_sha256)=64),
 review_config JSONB NOT NULL,
 extraction_started_at_utc TIMESTAMPTZ NOT NULL,
 extraction_finished_at_utc TIMESTAMPTZ NOT NULL,
 as_of_local TIMESTAMP WITHOUT TIME ZONE NOT NULL,
 analysis_timezone TEXT NOT NULL CHECK(analysis_timezone='America/Chicago'),
 cohort_start DATE NOT NULL,
 cohort_end DATE NOT NULL CHECK(cohort_end>cohort_start),
 service_types JSONB NOT NULL,
 loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 CHECK(extraction_finished_at_utc>=extraction_started_at_utc)
);
CREATE TABLE IF NOT EXISTS cfg.snapshot (
 singleton BOOLEAN PRIMARY KEY CHECK(singleton),
 snapshot_id TEXT NOT NULL UNIQUE REFERENCES cfg.observations(snapshot_id),
 as_of_local TIMESTAMP WITHOUT TIME ZONE NOT NULL
);
CREATE TABLE IF NOT EXISTS cfg.status_map (
 status TEXT PRIMARY KEY,
 is_terminal BOOLEAN NOT NULL,
 outcome_category TEXT NOT NULL CHECK(outcome_category IN
 ('administrative_completed','administrative_canceled','open')),
 review_version TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cfg.demo_policy (
 sr_type TEXT PRIMARY KEY,
 target_days NUMERIC CHECK(target_days>=0 AND target_days::text NOT IN ('NaN','Infinity','-Infinity'))
);
CREATE TABLE IF NOT EXISTS raw.requests (
 snapshot_id TEXT NOT NULL REFERENCES cfg.observations(snapshot_id),
 row_index INTEGER NOT NULL CHECK(row_index>=0),
 source_record JSONB NOT NULL CHECK(jsonb_typeof(source_record)='object'),
 PRIMARY KEY(snapshot_id,row_index)
);
CREATE TABLE IF NOT EXISTS stg.requests (
 snapshot_id TEXT NOT NULL REFERENCES cfg.observations(snapshot_id),
 row_index INTEGER NOT NULL,
 sr_number TEXT NOT NULL CHECK(length(trim(sr_number))>0),
 sr_type TEXT,
 sr_short_code TEXT,
 owner_department TEXT,
 status TEXT,
 origin TEXT,
 created_date TIMESTAMP WITHOUT TIME ZONE,
 last_modified_date TIMESTAMP WITHOUT TIME ZONE,
 closed_date TIMESTAMP WITHOUT TIME ZONE,
 duplicate BOOLEAN,
 legacy_record BOOLEAN,
 parent_sr_number TEXT,
 community_area INTEGER,
 extracted_at_utc TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(snapshot_id,sr_number),
 UNIQUE(snapshot_id,row_index),
 FOREIGN KEY(snapshot_id,row_index) REFERENCES raw.requests(snapshot_id,row_index)
);
CREATE TABLE IF NOT EXISTS audit.row_warnings (
 snapshot_id TEXT NOT NULL,
 row_index INTEGER NOT NULL,
 warning_code TEXT NOT NULL,
 PRIMARY KEY(snapshot_id,row_index,warning_code),
 FOREIGN KEY(snapshot_id,row_index) REFERENCES raw.requests(snapshot_id,row_index)
);
CREATE TABLE IF NOT EXISTS audit.run_counts (
 snapshot_id TEXT NOT NULL REFERENCES cfg.observations(snapshot_id),
 cohort_date DATE NOT NULL,
 sr_type TEXT NOT NULL,
 source_rows BIGINT NOT NULL CHECK(source_rows>=0),
 staged_rows BIGINT NOT NULL CHECK(staged_rows>=0),
 rejected_rows BIGINT NOT NULL CHECK(rejected_rows>=0),
 PRIMARY KEY(snapshot_id,cohort_date,sr_type),
 CHECK(source_rows=staged_rows+rejected_rows)
);
-- Safe current-only bridge for a future mart; the example CROSS JOIN must not
-- read the entire multi-observation staging table without this snapshot filter.
CREATE OR REPLACE VIEW stg.current_requests AS
 SELECT r.* FROM stg.requests r JOIN cfg.snapshot s USING(snapshot_id);
