package pginstancebackup

// The target is a single reviewed database and a single reviewed role. It
// receives only the ordinary PostgreSQL backing adapter's explicit public
// schema privilege profile, enumerating existing objects individually. The
// default grants use the exact database owner and public schema. No caller
// supplies SQL, object names, role flags, schema selection or privilege masks.
// The private postmaster advertises read-only by default; only this closed
// transaction requests READ WRITE.
const candidateAccessGrantSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE;
` + candidateAccessSessionSQL + `
DO $groundplane_grant$
DECLARE
  target_database CONSTANT text := '__database__';
  selected_role CONSTANT text := '__role__';
  target_oid oid;
  role_oid oid;
  public_oid oid;
  candidate_object record;
BEGIN
  IF current_user <> 'postgres' OR session_user <> 'postgres' OR current_database() <> target_database
    OR current_setting('server_version_num')::integer / 10000 <> 16 OR pg_is_in_recovery()
    OR EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
    OR EXISTS (SELECT 1 FROM pg_prepared_xacts)
    OR NOT (` + candidateAccessSupportedShapeSQL + `) THEN
    RAISE EXCEPTION 'candidate access grant has no private compatible catalog';
  END IF;

  SELECT d.oid INTO target_oid FROM pg_database d JOIN pg_roles o ON o.oid = d.datdba
     WHERE d.datname = target_database AND o.rolname = target_database AND d.datallowconn;
  SELECT r.oid INTO role_oid FROM pg_roles r WHERE r.rolname = selected_role AND r.rolcanlogin
     AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
     AND r.rolconnlimit = -1 AND r.rolvaliduntil IS NULL AND r.rolconfig IS NULL;
  SELECT oid INTO public_oid FROM pg_namespace WHERE nspname = 'public';
  IF target_oid IS NULL OR role_oid IS NULL OR public_oid IS NULL
    OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member = role_oid OR roleid = role_oid)
    OR EXISTS (SELECT 1 FROM pg_db_role_setting WHERE setrole = role_oid AND cardinality(setconfig) <> 0)
    OR has_database_privilege(role_oid, target_oid, 'CONNECT')
    OR has_database_privilege(role_oid, target_oid, 'CREATE')
    OR has_database_privilege(role_oid, target_oid, 'TEMPORARY')
    OR EXISTS (SELECT 1 FROM pg_shdepend WHERE dbid = target_oid AND refclassid = 'pg_authid'::regclass AND refobjid = role_oid)
    OR EXISTS (SELECT 1 FROM pg_database d CROSS JOIN LATERAL aclexplode(d.datacl) a
               WHERE d.oid = target_oid AND (a.grantee = role_oid OR a.grantor = role_oid))
    OR ((SELECT count(*) FROM (SELECT 1 FROM pg_class WHERE relnamespace = public_oid AND relkind IN ('r','p','v','m','S') LIMIT 4097) AS relations)
         + (SELECT count(*) FROM (SELECT 1 FROM pg_proc WHERE pronamespace = public_oid LIMIT 4097) AS routines)) > 4092 THEN
    RAISE EXCEPTION 'candidate access grant no longer owns its exact missing reviewed privilege';
  END IF;

  EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', target_database, selected_role);
  EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', selected_role);
  FOR candidate_object IN SELECT relname, relkind FROM pg_class
    WHERE relnamespace = public_oid AND relkind IN ('r','p','v','m','S') ORDER BY oid LOOP
    IF candidate_object.relkind = 'S' THEN
      EXECUTE format('GRANT SELECT, UPDATE, USAGE ON SEQUENCE public.%I TO %I', candidate_object.relname, selected_role);
    ELSE
      EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON TABLE public.%I TO %I',
                     candidate_object.relname, selected_role);
    END IF;
  END LOOP;
  FOR candidate_object IN SELECT oid::regprocedure AS identity FROM pg_proc WHERE pronamespace = public_oid ORDER BY oid LOOP
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', candidate_object.identity, selected_role);
  END LOOP;
  EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public ' ||
    'GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON TABLES TO %I', target_database, selected_role);
  EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public ' ||
    'GRANT SELECT, UPDATE, USAGE ON SEQUENCES TO %I', target_database, selected_role);
END;
$groundplane_grant$;
SELECT 'granted';
COMMIT;`
