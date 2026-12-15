-- Row-lock identities without granting the web runtime permission to edit users/roles.
CREATE OR REPLACE FUNCTION workflow.lock_user(p_id text)
RETURNS TABLE(user_id text,role text,active boolean,login_name text)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
 SELECT u.user_id,u.role,u.active,u.login_name FROM workflow.demo_users u
 WHERE u.user_id=p_id FOR SHARE OF u
$$;
REVOKE ALL ON FUNCTION workflow.lock_user(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION workflow.lock_user(text) TO chicago311_workflow_runtime;
