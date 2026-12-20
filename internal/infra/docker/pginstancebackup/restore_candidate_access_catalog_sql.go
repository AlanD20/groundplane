package pginstancebackup

const candidateAccessBeginSQL = `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
` + candidateAccessSessionSQL

const candidateAccessSessionSQL = `
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '2s';
SET LOCAL TIME ZONE 'UTC';
`

const candidateAccessServerGuardSQL = `
WHERE current_user = 'postgres' AND session_user = 'postgres'
  AND current_setting('server_version_num')::integer / 10000 = 16
  AND NOT pg_is_in_recovery()
  AND NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
  AND NOT EXISTS (SELECT 1 FROM pg_prepared_xacts);
COMMIT;`

// Select individual catalog columns only. No password, password verifier,
// connection URI, routine body or role setting value is returned.
const candidateAccessClusterSQL = candidateAccessBeginSQL + `
WITH roles AS MATERIALIZED (
 SELECT r.rolname AS name, r.rolcanlogin AS login,
  r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
  OR r.rolconnlimit <> -1 OR r.rolvaliduntil IS NOT NULL OR r.rolconfig IS NOT NULL
  OR EXISTS (SELECT 1 FROM pg_db_role_setting s WHERE s.setrole = r.oid AND cardinality(s.setconfig) <> 0)
  OR EXISTS (SELECT 1 FROM pg_shdepend d WHERE d.refclassid = 'pg_authid'::regclass AND d.refobjid = r.oid
      AND ((d.dbid = 0 AND d.classid <> 'pg_database'::regclass)
       OR d.dbid IN (SELECT oid FROM pg_database WHERE datname IN ('postgres','template0','template1'))
       OR (d.dbid = 0 AND d.classid = 'pg_database'::regclass AND d.objid IN
          (SELECT oid FROM pg_database WHERE datname IN ('postgres','template0','template1'))))) AS elevated
 FROM pg_roles r ORDER BY r.rolname COLLATE "C" LIMIT 257
), databases AS MATERIALIZED (
 SELECT d.datname AS name, r.rolname AS owner, d.datallowconn AS "AllowConnections"
 FROM pg_database d LEFT JOIN pg_roles r ON r.oid = d.datdba
 WHERE d.datname NOT IN ('postgres','template0','template1')
 ORDER BY d.datname COLLATE "C" LIMIT 129
), memberships AS MATERIALIZED (
 SELECT m.rolname AS member, r.rolname AS role
 FROM pg_auth_members a LEFT JOIN pg_roles m ON m.oid = a.member LEFT JOIN pg_roles r ON r.oid = a.roleid
 ORDER BY a.member, a.roleid, a.grantor LIMIT 2049
)
SELECT jsonb_build_object('start', EXTRACT(EPOCH FROM pg_postmaster_start_time())::text,
 'roles', COALESCE((SELECT jsonb_agg(roles) FROM roles), '[]'::jsonb),
 'databases', COALESCE((SELECT jsonb_agg(databases) FROM databases), '[]'::jsonb),
 'memberships', COALESCE((SELECT jsonb_agg(memberships) FROM memberships), '[]'::jsonb))
` + candidateAccessServerGuardSQL

const candidateAccessSupportedShapeSQL = `EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'public')
 AND NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname NOT IN ('public','information_schema','pg_catalog','pg_toast')
                  AND nspname !~ '^pg_(toast_)?temp_[0-9]+$')
 AND NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname <> 'plpgsql')
 AND NOT EXISTS (SELECT 1 FROM pg_foreign_server)
 AND NOT EXISTS (SELECT 1 FROM pg_subscription)
 AND NOT EXISTS (SELECT 1 FROM pg_event_trigger)
 AND NOT EXISTS (SELECT 1 FROM pg_proc f JOIN pg_namespace n ON f.pronamespace = n.oid
                 WHERE n.nspname = 'public' AND (f.prosecdef OR f.prokind = 'p'))
 AND NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
                 WHERE n.nspname = 'public' AND (c.relkind = 'f' OR c.relrowsecurity OR c.relforcerowsecurity))`

// The supported managed grant is the native public schema profile. A custom
// schema, extension, foreign server, row-level policy or privileged routine
// can change effective access in ways that this proof deliberately rejects.
// The exact ACL comparison uses the direct reviewed grantee. PUBLIC-only and
// inherited rights cannot stand in for Groundplane's explicit grants.
const candidateAccessDatabaseSQL = candidateAccessBeginSQL + `
WITH db AS MATERIALIZED (SELECT * FROM pg_database WHERE datname = current_database()),
public_schema AS MATERIALIZED (SELECT * FROM pg_namespace WHERE nspname = 'public'),
reviewed AS MATERIALIZED (SELECT oid, rolname FROM pg_roles WHERE rolname IN (__reviewed_roles__)),
objects AS MATERIALIZED (
 SELECT 'pg_database'::regclass::oid AS classid, db.oid AS objid, db.datacl AS acl, ARRAY['CONNECT'] AS required FROM db
 UNION ALL
 SELECT 'pg_namespace'::regclass::oid, p.oid, p.nspacl, ARRAY['USAGE'] FROM public_schema p
 UNION ALL
 SELECT 'pg_class'::regclass::oid, c.oid, c.relacl,
   CASE WHEN c.relkind = 'S' THEN ARRAY['SELECT','UPDATE','USAGE']
   ELSE ARRAY['DELETE','INSERT','REFERENCES','SELECT','TRIGGER','TRUNCATE','UPDATE'] END
 FROM pg_class c JOIN public_schema p ON c.relnamespace = p.oid WHERE c.relkind IN ('r','p','v','m','S')
 UNION ALL
 SELECT 'pg_proc'::regclass::oid, f.oid, f.proacl, ARRAY['EXECUTE']
 FROM pg_proc f JOIN public_schema p ON f.pronamespace = p.oid
 UNION ALL
 SELECT 'pg_default_acl'::regclass::oid, a.oid, a.defaclacl,
   CASE WHEN kind = 'S' THEN ARRAY['SELECT','UPDATE','USAGE']
   ELSE ARRAY['DELETE','INSERT','REFERENCES','SELECT','TRIGGER','TRUNCATE','UPDATE'] END
 FROM (VALUES ('r'::"char"), ('S'::"char")) AS expected(kind) CROSS JOIN db CROSS JOIN public_schema p
 LEFT JOIN pg_default_acl a ON a.defaclrole = db.datdba AND a.defaclnamespace = p.oid AND a.defaclobjtype = kind
 LIMIT 4097
), shared_dependencies AS MATERIALIZED (
 SELECT d.refobjid AS role_id, d.classid, d.objid, d.objsubid, d.deptype
 FROM pg_shdepend d JOIN reviewed r ON r.oid = d.refobjid CROSS JOIN db
 WHERE d.dbid = db.oid AND d.refclassid = 'pg_authid'::regclass
 LIMIT 4097
), supported AS MATERIALIZED (
 SELECT (` + candidateAccessSupportedShapeSQL + `)
 AND (SELECT count(*) FROM objects) <= 4096
 AND (SELECT count(*) FROM shared_dependencies) <= 4096 AS value
), observed AS (
 SELECT r.rolname AS role, has_database_privilege(r.oid, db.oid, 'CONNECT') AS connect,
  has_database_privilege(r.oid, db.oid, 'CREATE') AS "create",
  has_database_privilege(r.oid, db.oid, 'TEMPORARY') AS temporary,
  (SELECT count(*) FROM shared_dependencies) <= 4096
  AND NOT EXISTS (SELECT 1 FROM shared_dependencies d WHERE d.role_id = r.oid) AS no_local_reference,
  supported.value AS supported,
  supported.value
   AND has_schema_privilege(r.oid, p.oid, 'USAGE') AND NOT has_schema_privilege(r.oid, p.oid, 'CREATE')
   AND NOT EXISTS (SELECT 1 FROM shared_dependencies d WHERE d.role_id = r.oid
      AND (d.objsubid <> 0 OR d.deptype <> 'a'
           OR NOT EXISTS (SELECT 1 FROM objects o WHERE o.classid = d.classid AND o.objid = d.objid)))
   AND NOT EXISTS (SELECT 1 FROM objects o WHERE o.objid IS NULL OR o.required IS DISTINCT FROM
     (SELECT array_agg(a.privilege_type ORDER BY a.privilege_type COLLATE "C") FROM aclexplode(o.acl) a
       WHERE a.grantee = r.oid AND NOT a.is_grantable))
   AND NOT EXISTS (SELECT 1 FROM objects o CROSS JOIN LATERAL aclexplode(o.acl) a
       WHERE (a.grantee = r.oid AND a.is_grantable) OR a.grantor = r.oid) AS managed_acl
 FROM reviewed r CROSS JOIN db CROSS JOIN supported LEFT JOIN public_schema p ON true
)
SELECT jsonb_build_object('start', EXTRACT(EPOCH FROM pg_postmaster_start_time())::text,
 'database', current_database(), 'owner', (SELECT pg_get_userbyid(datdba) FROM db),
 'rows', COALESCE((SELECT jsonb_agg(observed) FROM observed), '[]'::jsonb))
` + candidateAccessServerGuardSQL
