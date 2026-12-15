-- Original synthetic fixture; NEW isolated database only. No deletion/reset commands.
CREATE SCHEMA stg;
CREATE SCHEMA cfg;
CREATE SCHEMA audit;
CREATE TABLE stg.requests(sr_number TEXT PRIMARY KEY,sr_type TEXT,owner_department TEXT,
 status TEXT,created_date TIMESTAMP,closed_date TIMESTAMP,duplicate BOOLEAN,
 legacy_record BOOLEAN,community_area INT,extracted_at_utc TIMESTAMPTZ);
CREATE TABLE cfg.status_map(status TEXT PRIMARY KEY,is_terminal BOOLEAN NOT NULL);
CREATE TABLE cfg.demo_policy(sr_type TEXT PRIMARY KEY,target_days NUMERIC
 CHECK(target_days>=0 AND target_days::text NOT IN ('NaN','Infinity','-Infinity')));
CREATE TABLE cfg.snapshot(singleton BOOLEAN PRIMARY KEY CHECK(singleton),
 snapshot_id TEXT NOT NULL UNIQUE,as_of_local TIMESTAMP NOT NULL);
CREATE TABLE audit.run_counts(snapshot_id TEXT,cohort_date DATE,sr_type TEXT,
 source_rows BIGINT NOT NULL,staged_rows BIGINT NOT NULL,rejected_rows BIGINT NOT NULL,
 PRIMARY KEY(snapshot_id,cohort_date,sr_type),
 CHECK(source_rows=staged_rows+rejected_rows),
 CHECK(source_rows>=0 AND staged_rows>=0 AND rejected_rows>=0));
INSERT INTO cfg.status_map VALUES('DEMO_OPEN',FALSE),('DEMO_CLOSED',TRUE);
INSERT INTO cfg.demo_policy VALUES('DEMO_TYPE',7);
INSERT INTO cfg.snapshot VALUES(TRUE,'DEMO_SNAPSHOT','2025-02-01');
INSERT INTO stg.requests VALUES
 ('DEMO_A','DEMO_TYPE','DEMO_OWNER','DEMO_CLOSED','2025-01-01','2025-01-08',FALSE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_B','DEMO_TYPE','DEMO_OWNER','DEMO_OPEN','2025-01-01',NULL,FALSE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_C','DEMO_TYPE','DEMO_OWNER','DEMO_CLOSED','2025-01-01',NULL,FALSE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_D','DEMO_TYPE','DEMO_OWNER','DEMO_OPEN','2025-01-01',NULL,TRUE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_E','DEMO_TYPE','DEMO_OWNER','DEMO_UNKNOWN','2025-01-01',NULL,FALSE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_F','DEMO_NO_TARGET','DEMO_OWNER','DEMO_OPEN','2025-01-01',NULL,FALSE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_G','DEMO_TYPE','DEMO_OWNER','DEMO_OPEN','2025-02-02',NULL,FALSE,FALSE,1,'2025-02-01T06:00:00Z'),
 ('DEMO_H','DEMO_TYPE','DEMO_OWNER','DEMO_OPEN','2025-01-01',NULL,FALSE,NULL,1,'2025-02-01T06:00:00Z');
-- One extra synthetic source row failed parsing and is preserved in a reject log.
INSERT INTO audit.run_counts VALUES
 ('DEMO_SNAPSHOT','2025-01-01','DEMO_TYPE',7,6,1),
 ('DEMO_SNAPSHOT','2025-02-02','DEMO_TYPE',1,1,0),
 ('DEMO_SNAPSHOT','2025-01-01','DEMO_NO_TARGET',1,1,0);
