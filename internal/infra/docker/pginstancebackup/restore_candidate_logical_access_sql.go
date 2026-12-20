package pginstancebackup

const logicalCandidateInitializeRolesSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE;
` + candidateAccessSessionSQL + `
DO $groundplane_logical_roles$
DECLARE
  target_db CONSTANT text := '__database__';
  target_owner CONSTANT text := '__owner__';
  approved_roles CONSTANT text[] := ARRAY[__roles__];
  selected_role text;
BEGIN
  IF current_user <> 'postgres' OR session_user <> 'postgres' OR current_database() <> 'postgres'
    OR current_setting('server_version_num')::integer / 10000 <> 16 OR pg_is_in_recovery()
    OR EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
    OR EXISTS (SELECT 1 FROM pg_prepared_xacts)
    OR EXISTS (SELECT 1 FROM pg_database WHERE datname NOT IN ('postgres','template0','template1', target_db))
    OR NOT EXISTS (SELECT 1 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
         WHERE d.datname = target_db AND d.datallowconn AND r.rolname = target_owner) THEN
    RAISE EXCEPTION 'logical candidate lost its exact selected database';
  END IF;
  FOREACH selected_role IN ARRAY approved_roles LOOP
    IF selected_role = target_owner OR EXISTS (SELECT 1 FROM pg_roles WHERE rolname = selected_role) THEN
      RAISE EXCEPTION 'logical candidate no longer requires exactly the reviewed missing role';
    END IF;
    EXECUTE format('CREATE ROLE %I NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS', selected_role);
  END LOOP;
END;
$groundplane_logical_roles$;
COMMIT;
SELECT 'initialized';`

const logicalCandidatePasswordInstallSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE;
` + candidatePasswordQuietSQL + `
DO $groundplane_logical_password$
DECLARE
  selected_role CONSTANT text := '%s';
  selected_password CONSTANT text := '%s';
  target_db CONSTANT text := '%s';
  target_owner CONSTANT text := '%s';
  role_oid oid;
BEGIN
  IF current_user <> 'postgres' OR session_user <> 'postgres' OR current_database() <> 'postgres'
     OR current_setting('server_version_num')::integer / 10000 <> 16 OR pg_is_in_recovery()
     OR EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
     OR EXISTS (SELECT 1 FROM pg_prepared_xacts)
     OR EXISTS (SELECT 1 FROM pg_database WHERE datname NOT IN ('postgres','template0','template1', target_db))
     OR NOT EXISTS (SELECT 1 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
          WHERE d.datname = target_db AND d.datallowconn AND r.rolname = target_owner) THEN
    RAISE EXCEPTION 'logical candidate credential has no exact private catalog';
  END IF;
  SELECT r.oid INTO role_oid FROM pg_roles r WHERE r.rolname = selected_role
    AND r.rolconnlimit = -1 AND r.rolvaliduntil IS NULL AND r.rolconfig IS NULL
    AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls);
  IF role_oid IS NULL
    OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member = role_oid OR roleid = role_oid)
    OR EXISTS (SELECT 1 FROM pg_db_role_setting WHERE setrole = role_oid AND cardinality(setconfig) <> 0)
    OR EXISTS (SELECT 1 FROM pg_database WHERE datdba = role_oid AND datname <> target_db) THEN
    RAISE EXCEPTION 'logical candidate role differs from the reviewed private access';
  END IF;
  EXECUTE format('ALTER ROLE %%I LOGIN PASSWORD %%L', selected_role, selected_password);
END;
$groundplane_logical_password$;
COMMIT;
SELECT 'applied';`
