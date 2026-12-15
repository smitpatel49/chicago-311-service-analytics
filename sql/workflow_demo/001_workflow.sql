CREATE SCHEMA workflow;
CREATE TABLE workflow.project_identity (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 project_key text NOT NULL CHECK(project_key='chicago311-synthetic-workflow-v1'),
 environment_id text NOT NULL UNIQUE,
 schema_version integer NOT NULL CHECK(schema_version=1),
 policy_version text NOT NULL
);
CREATE TABLE workflow.demo_users (
 user_id text PRIMARY KEY CHECK(user_id ~ '^DEMO-USER-[0-9a-f-]{36}$'),
 environment_id text NOT NULL REFERENCES workflow.project_identity(environment_id),
 login_name text NOT NULL UNIQUE,
 password_hash text NOT NULL,
 role text NOT NULL CHECK(role IN ('Triage Analyst','Queue Lead','Worker','Verifier','Data Steward')),
 active boolean NOT NULL DEFAULT true
);
CREATE TABLE workflow.demo_cases (
 case_id text PRIMARY KEY CHECK(case_id ~ '^DEMO-[0-9a-f-]{36}$'),
 environment_id text NOT NULL REFERENCES workflow.project_identity(environment_id),
 summary text NOT NULL CHECK(length(btrim(summary)) BETWEEN 1 AND 240),
 state text NOT NULL CHECK(state IN ('NEW','TRIAGED','ASSIGNED','IN_PROGRESS','RESOLVED','CLOSED','CANCELED')),
 category text CHECK(category IN ('CAT_A','CAT_B','CAT_C')),
 priority text CHECK(priority IN ('LOW','NORMAL','HIGH')),
 triage_rationale text,
 duplicate_disposition text NOT NULL CHECK(duplicate_disposition IN ('UNREVIEWED','NOT_DUPLICATE','DUPLICATE')),
 parent_case_id text REFERENCES workflow.demo_cases(case_id) DEFERRABLE INITIALLY DEFERRED,
 unlinked_reason text,
 assignee_id text REFERENCES workflow.demo_users(user_id),
 blocked boolean NOT NULL DEFAULT false,
 episode integer NOT NULL CHECK(episode>=1),
 version integer NOT NULL CHECK(version>=1),
 current_resolution_event_id text,
 created_at_utc timestamptz NOT NULL,
 updated_at_utc timestamptz NOT NULL,
 CHECK(parent_case_id IS NULL OR parent_case_id<>case_id),
 CHECK((category IS NULL AND priority IS NULL AND triage_rationale IS NULL
        AND state IN ('NEW','CANCELED') AND duplicate_disposition='UNREVIEWED')
    OR (category IS NOT NULL AND priority IS NOT NULL AND triage_rationale IS NOT NULL AND length(btrim(triage_rationale)) BETWEEN 1 AND 500
        AND state<>'NEW' AND duplicate_disposition<>'UNREVIEWED')),
 CHECK((duplicate_disposition IN ('UNREVIEWED','NOT_DUPLICATE') AND parent_case_id IS NULL AND unlinked_reason IS NULL)
    OR (duplicate_disposition='DUPLICATE' AND
       ((parent_case_id IS NOT NULL AND unlinked_reason IS NULL)
        OR (parent_case_id IS NULL AND unlinked_reason IS NOT NULL AND length(btrim(unlinked_reason)) BETWEEN 1 AND 500)))),
 CHECK((state IN ('ASSIGNED','IN_PROGRESS','RESOLVED','CLOSED'))=(assignee_id IS NOT NULL)),
 CHECK((state IN ('RESOLVED','CLOSED'))=(current_resolution_event_id IS NOT NULL)),
 CHECK(NOT blocked OR state IN ('ASSIGNED','IN_PROGRESS'))
);
CREATE TABLE workflow.demo_events (
 event_id text PRIMARY KEY,
 environment_id text NOT NULL REFERENCES workflow.project_identity(environment_id),
 operation_id text NOT NULL UNIQUE,
 case_id text NOT NULL REFERENCES workflow.demo_cases(case_id),
 event_seq integer NOT NULL CHECK(event_seq>=1),
 episode integer NOT NULL CHECK(episode>=1),
 actor_id text NOT NULL REFERENCES workflow.demo_users(user_id),
 role_snapshot text NOT NULL,
 action text NOT NULL,
 reason text NOT NULL CHECK(length(btrim(reason)) BETWEEN 1 AND 500),
 from_state text,
 to_state text NOT NULL,
 payload jsonb NOT NULL,
 changes jsonb NOT NULL,
 recorded_at_utc timestamptz NOT NULL,
 UNIQUE(case_id,event_seq)
);
CREATE TABLE workflow.demo_operations (
 environment_id text NOT NULL REFERENCES workflow.project_identity(environment_id),
 operation_id text NOT NULL,
 actor_id text NOT NULL REFERENCES workflow.demo_users(user_id),
 create_token text,
 case_id text NOT NULL REFERENCES workflow.demo_cases(case_id),
 canonical_intent text NOT NULL,
 intent_sha256 text NOT NULL,
 response_status integer NOT NULL CHECK(response_status IN (200,201)),
 response_body jsonb NOT NULL,
 event_id text NOT NULL UNIQUE REFERENCES workflow.demo_events(event_id) DEFERRABLE INITIALLY DEFERRED,
 PRIMARY KEY(environment_id,operation_id),
 UNIQUE(environment_id,actor_id,create_token)
);
ALTER TABLE workflow.demo_events ADD FOREIGN KEY(environment_id,operation_id)
 REFERENCES workflow.demo_operations(environment_id,operation_id) DEFERRABLE INITIALLY DEFERRED;
ALTER TABLE workflow.demo_cases ADD FOREIGN KEY(current_resolution_event_id)
 REFERENCES workflow.demo_events(event_id) DEFERRABLE INITIALLY DEFERRED;
CREATE INDEX case_queue_order ON workflow.demo_cases(updated_at_utc DESC,case_id);
CREATE INDEX case_queue_filter ON workflow.demo_cases(state,category,priority,assignee_id);
CREATE FUNCTION workflow.check_history() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE c workflow.demo_cases; last_event workflow.demo_events; total integer;
BEGIN
 SELECT * INTO c FROM workflow.demo_cases WHERE case_id=NEW.case_id;
 SELECT count(*) INTO total FROM workflow.demo_events WHERE case_id=NEW.case_id;
 SELECT * INTO last_event FROM workflow.demo_events WHERE case_id=NEW.case_id ORDER BY event_seq DESC LIMIT 1;
 IF total<>c.version OR last_event.event_seq<>c.version OR last_event.to_state<>c.state
    OR last_event.episode<>c.episode OR last_event.recorded_at_utc<>c.updated_at_utc
    OR (c.current_resolution_event_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM workflow.demo_events e
        WHERE e.event_id=c.current_resolution_event_id AND e.case_id=c.case_id AND e.episode=c.episode AND e.action='RESOLVE'))
    OR EXISTS(SELECT 1 FROM workflow.demo_events e JOIN workflow.demo_operations o ON o.event_id=e.event_id
              WHERE e.case_id=NEW.case_id AND (o.operation_id<>e.operation_id OR o.case_id<>e.case_id)) THEN
   RAISE EXCEPTION 'Workflow history invariant failed' USING ERRCODE='23514';
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER case_history AFTER INSERT OR UPDATE ON workflow.demo_cases
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION workflow.check_history();
CREATE CONSTRAINT TRIGGER event_history AFTER INSERT ON workflow.demo_events
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION workflow.check_history();
REVOKE ALL ON SCHEMA workflow FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA workflow FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA workflow FROM PUBLIC;
GRANT USAGE ON SCHEMA workflow TO chicago311_workflow_runtime;
GRANT SELECT ON ALL TABLES IN SCHEMA workflow TO chicago311_workflow_runtime;
GRANT INSERT,UPDATE ON workflow.demo_cases TO chicago311_workflow_runtime;
GRANT INSERT ON workflow.demo_events,workflow.demo_operations TO chicago311_workflow_runtime;
GRANT EXECUTE ON FUNCTION workflow.check_history() TO chicago311_workflow_runtime;
