package pginstancebackup

const candidatePasswordQuietSQL = candidateAccessSessionSQL + `
SET LOCAL log_statement = 'none';
SET LOCAL log_min_duration_statement = '-1';
SET LOCAL log_min_duration_sample = '-1';
SET LOCAL log_min_error_statement = 'panic';
`

const candidatePasswordInstallSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE;
` + candidatePasswordQuietSQL + `
DO $groundplane_password$
DECLARE
  selected_role CONSTANT text := '%s';
  selected_password CONSTANT text := '%s';
  role_oid oid;
BEGIN
  IF current_user <> 'postgres' OR session_user <> 'postgres' OR current_database() <> 'postgres'
     OR current_setting('server_version_num')::integer / 10000 <> 16 OR pg_is_in_recovery()
     OR EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
     OR EXISTS (SELECT 1 FROM pg_prepared_xacts) THEN
    RAISE EXCEPTION 'candidate credential has no private compatible catalog';
  END IF;
  SELECT r.oid INTO role_oid FROM pg_authid r
    WHERE r.rolname = selected_role AND r.rolconnlimit = -1 AND r.rolvaliduntil IS NULL
      AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls);
  IF role_oid IS NULL
    OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member = role_oid OR roleid = role_oid)
    OR EXISTS (SELECT 1 FROM pg_db_role_setting WHERE setrole = role_oid AND cardinality(setconfig) <> 0)
    OR NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = selected_role AND datdba = role_oid AND datallowconn) THEN
    RAISE EXCEPTION 'candidate credential no longer owns its reviewed role and database';
  END IF;
  EXECUTE format('ALTER ROLE %%I LOGIN PASSWORD %%L', selected_role, selected_password);
END;
$groundplane_password$;
COMMIT;
SELECT 'applied';`

const candidatePasswordVerifySQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
` + candidatePasswordQuietSQL + `
SELECT 'verified'
FROM pg_authid r
WHERE r.rolname = '%s' AND r.rolcanlogin AND r.rolpassword = '%s'
  AND current_user = 'postgres' AND session_user = 'postgres' AND current_database() = 'postgres'
  AND current_setting('server_version_num')::integer / 10000 = 16 AND NOT pg_is_in_recovery()
  AND NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
  AND NOT EXISTS (SELECT 1 FROM pg_prepared_xacts);
COMMIT;`
