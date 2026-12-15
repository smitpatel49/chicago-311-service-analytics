-- WA08 synthetic-only SELECT projection. No CREATE/ALTER/INSERT/UPDATE/DELETE.
-- Execute in one REPEATABLE READ READ ONLY transaction after workflow identity.
-- One UTC observation parameter; no City schema or cross-project connection.
WITH report_clock AS (SELECT %s::timestamptz AS observed),
links AS (
 SELECT e.event_id,count(o.event_id) AS total,
 count(o.event_id) FILTER (WHERE o.operation_id=e.operation_id AND o.case_id=e.case_id AND o.actor_id=e.actor_id) AS matched
 FROM workflow.demo_events e LEFT JOIN workflow.demo_operations o ON o.event_id=e.event_id GROUP BY e.event_id
), ordered AS (
 SELECT e.*, lag(recorded_at_utc) OVER(PARTITION BY case_id ORDER BY event_seq) AS previous_time
 FROM workflow.demo_events e
), event_rows AS (
 SELECT e.case_id,e.event_id,e.event_seq,e.episode,e.action,coalesce(e.from_state,'Intake') AS from_state,e.to_state,
 e.role_snapshot AS role,to_char(e.recorded_at_utc AT TIME ZONE 'UTC','YYYY-MM-DD') AS event_day,e.recorded_at_utc,
 CASE WHEN (e.changes->'before') ? 'assignee_id' THEN coalesce(e.changes->'before'->>'assignee_id','Unassigned') ELSE 'Unknown' END AS owner_before,
 CASE WHEN (e.changes->'after') ? 'assignee_id' THEN coalesce(e.changes->'after'->>'assignee_id','Unassigned') ELSE 'Unknown' END AS owner_after,
 (l.total=1 AND l.matched=1)::int AS operation_matches,
 (e.previous_time IS NULL OR e.recorded_at_utc>=e.previous_time)::int AS clock_order_valid,
 (e.from_state IS NOT NULL AND e.from_state<>e.to_state)::int AS state_change,
 (e.action='SET_BLOCK' AND (e.changes->'before'->>'blocked') IS NOT NULL AND
  (e.changes->'after'->>'blocked') IS NOT NULL AND
  (e.changes->'before'->>'blocked')<>(e.changes->'after'->>'blocked'))::int AS block_change
 FROM ordered e JOIN links l USING(event_id)
), case_rows AS (
 SELECT c.case_id,c.state,coalesce(c.category,'Unclassified') AS category,
 coalesce(c.priority,'Unclassified') AS priority,coalesce(c.assignee_id,'Unassigned') AS current_owner,
 c.blocked::int AS blocked,c.episode AS current_episode,c.version,
 CASE c.state WHEN 'CLOSED' THEN 'Completed' WHEN 'CANCELED' THEN 'Canceled' ELSE 'Nonterminal' END AS outcome,
 CASE WHEN c.state NOT IN ('CLOSED','CANCELED') AND r.observed>=c.created_at_utc
 THEN extract(epoch FROM (r.observed-c.created_at_utc))/3600.0 END::double precision AS open_age_hours,
 EXISTS(SELECT 1 FROM event_rows e WHERE e.case_id=c.case_id AND e.operation_matches=0)::int AS audit_exception,
 c.created_at_utc,c.updated_at_utc
 FROM workflow.demo_cases c CROSS JOIN report_clock r
), ep_ranked AS (
 SELECT e.*,row_number() OVER(PARTITION BY case_id,episode ORDER BY event_seq) AS first_rank,
 row_number() OVER(PARTITION BY case_id,episode ORDER BY event_seq DESC) AS last_rank,
 lag(recorded_at_utc) OVER(PARTITION BY case_id,episode ORDER BY event_seq) AS ep_previous
 FROM workflow.demo_events e
), ep_grouped AS (
 SELECT case_id,episode,max(recorded_at_utc) FILTER(WHERE first_rank=1) AS start_at_utc,
 max(recorded_at_utc) FILTER(WHERE last_rank=1) AS last_at_utc,
 max(to_state) FILTER(WHERE last_rank=1) AS last_state,
 bool_and(ep_previous IS NULL OR recorded_at_utc>=ep_previous) AS valid_clock
 FROM ep_ranked GROUP BY case_id,episode
), episode_rows AS (
 SELECT e.case_id,e.case_id||'/'||e.episode AS episode_key,e.episode,
 CASE e.last_state WHEN 'CLOSED' THEN 'Completed' WHEN 'CANCELED' THEN 'Canceled' ELSE 'Nonterminal' END AS outcome,
 (e.episode=c.episode)::int AS current_episode,e.start_at_utc,
 CASE WHEN e.last_state IN ('CLOSED','CANCELED') THEN e.last_at_utc END AS end_at_utc,
 (e.last_state IN ('CLOSED','CANCELED') AND e.valid_clock AND e.last_at_utc>=e.start_at_utc)::int AS duration_eligible,
 CASE WHEN e.last_state IN ('CLOSED','CANCELED') AND e.valid_clock AND e.last_at_utc>=e.start_at_utc
 THEN extract(epoch FROM (e.last_at_utc-e.start_at_utc))/3600.0 END::double precision AS elapsed_hours,
 e.valid_clock::int AS clock_order_valid
 FROM ep_grouped e JOIN workflow.demo_cases c USING(case_id)
)
