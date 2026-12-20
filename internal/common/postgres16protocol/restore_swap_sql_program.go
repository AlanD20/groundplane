package postgres16protocol

// GrantSteps sets CONNECT before applying the public schema grants. A partial
// grant or revocation must never turn into full access through a restore.
// Check in the live database, where PostgreSQL stores default privileges.
const restoreSwapCheckGrants = `
DO $gp$ BEGIN
 IF current_database() <> @live@ OR EXISTS (
   SELECT FROM pg_database d, LATERAL aclexplode(d.datacl) connection_acl
   CROSS JOIN (VALUES ('r'::"char", 'r'::"char"), ('S'::"char", 's'::"char")) AS kind(objtype, acltype)
   CROSS JOIN LATERAL aclexplode(acldefault(kind.acltype, d.datdba)) required
   WHERE d.datname = current_database() AND connection_acl.grantee <> d.datdba
     AND required.grantee = d.datdba AND NOT EXISTS (
       SELECT FROM pg_default_acl a, LATERAL aclexplode(a.defaclacl) granted
       WHERE a.defaclrole = d.datdba AND a.defaclnamespace = to_regnamespace('public')
         AND a.defaclobjtype = kind.objtype AND granted.grantee = connection_acl.grantee
         AND granted.privilege_type = required.privilege_type
     )
 ) THEN
   RAISE EXCEPTION 'restore database has incomplete consumer grants';
 END IF;
END $gp$;`

// Only the Attach owner's ACL and GP's direct CONNECT grants are supported.
const restoreSwapScope = `
WITH db AS (
 SELECT d.*, shobj_description(oid, 'pg_database') AS mark,
        jsonb_build_array(encoding, datlocprovider, datcollate, datctype,
                          daticulocale, daticurules, dattablespace) AS locale,
        ARRAY(SELECT grantee FROM aclexplode(datacl) WHERE grantee <> datdba ORDER BY grantee) AS grantees,
        (SELECT count(*) FILTER (WHERE grantee = datdba) = 3
             AND bool_and(grantor = datdba AND grantee <> 0 AND NOT is_grantable
                          AND (grantee = datdba OR privilege_type = 'CONNECT'))
           FROM aclexplode(datacl)) AS attach_acl
 FROM pg_database d WHERE datname IN (@live@, @candidate@, @prior@, 'template0')
), scope AS (
 SELECT l.oid AS live_oid, l.grantees, l.datconnlimit, l.mark,
        c.oid AS candidate_oid, c.mark AS candidate_mark, p.oid AS prior_oid, p.mark AS prior_mark,
        l.datdba = (SELECT oid FROM pg_roles WHERE rolname = @role@)
          AND l.datallowconn AND NOT l.datistemplate AND l.attach_acl AND l.locale = t.locale
          AND l.datcollversion IS NOT DISTINCT FROM pg_database_collation_actual_version(t.oid) AS live_valid,
        c.datdba = (SELECT oid FROM pg_roles WHERE rolname = 'postgres') AND NOT c.datistemplate AND c.locale = t.locale
          AND c.datcollversion IS NOT DISTINCT FROM l.datcollversion AS candidate_valid,
        NOT c.datallowconn AND c.datacl IS NULL AND c.mark IS NULL AND c.datconnlimit = -1 AS fresh,
        c.datallowconn AND c.datconnlimit = l.datconnlimit
          AND (SELECT count(*) = 4 AND bool_and(grantor = c.datdba AND NOT is_grantable
                      AND (grantee = c.datdba OR grantee = l.datdba AND privilege_type = 'CREATE'))
               FROM aclexplode(c.datacl)) AS private,
        p.datdba = (SELECT oid FROM pg_roles WHERE rolname = 'postgres') AND NOT p.datallowconn AND NOT p.datistemplate AS prior_valid,
        split_part(l.mark, '|', 4) AS retired_oid,
        format('gp-restore-v1|%s|%s|%s|%s|%s|%s|%s', @nonce@, l.datname, l.oid, c.oid,
               l.datdba, l.datconnlimit, l.grantees) AS plan,
        format('gp-restore-v1|%s|%s|%s|%s|%s|%s|%s', @nonce@, l.datname, split_part(l.mark, '|', 4),
               l.oid, l.datdba, l.datconnlimit, l.grantees) AS installed
 FROM db l JOIN db t ON t.datname = 'template0'
 LEFT JOIN db c ON c.datname = @candidate@
 LEFT JOIN db p ON p.datname = @prior@
 WHERE l.datname = @live@
), checked AS (
 SELECT *, CASE
   WHEN live_valid IS NOT TRUE THEN 'invalid'
   WHEN candidate_oid IS NULL AND mark = installed || '|promoted'
     AND retired_oid ~ '^[1-9][0-9]{0,9}$' AND retired_oid <> live_oid::text THEN
     CASE WHEN prior_oid IS NULL THEN 'clean'
          WHEN prior_valid AND prior_oid::text = retired_oid AND prior_mark = installed || '|retired'
            THEN 'promoted'
          ELSE 'invalid' END
   WHEN prior_oid IS NULL AND candidate_valid AND private THEN
     CASE WHEN candidate_mark = plan || '|initializing' THEN 'initializing'
          WHEN candidate_mark = plan || '|prepared' THEN 'prepared'
          WHEN candidate_mark = plan || '|granted' THEN 'granted'
          ELSE 'invalid' END
   WHEN candidate_oid IS NULL AND prior_oid IS NULL AND split_part(mark, '|', 2) IS DISTINCT FROM @nonce@
     THEN 'absent'
   ELSE 'invalid'
 END AS phase FROM scope
)
`

const restoreSwapRequireAbsent = `
DO $gp$ BEGIN
 IF (SELECT phase FROM pg_temp.restore_swap_scope) IS DISTINCT FROM 'absent' THEN
   RAISE EXCEPTION 'restore databases are not in the initial state';
 END IF;
END $gp$;`

const restoreSwapPrepare = `
DO $gp$ DECLARE s record; BEGIN
 SELECT * INTO s FROM pg_temp.restore_swap_scope;
 IF (s.live_valid AND s.prior_oid IS NULL AND s.candidate_valid AND s.fresh) IS NOT TRUE THEN
   RAISE EXCEPTION 'restore database preparation identity mismatch';
 END IF;
 EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', @candidate@);
 EXECUTE format('GRANT CREATE ON DATABASE %I TO %I', @candidate@, @role@);
 EXECUTE format('COMMENT ON DATABASE %I IS %L', @candidate@, s.plan || '|initializing');
 EXECUTE format('ALTER DATABASE %I WITH CONNECTION LIMIT %s ALLOW_CONNECTIONS true',
                @candidate@, s.datconnlimit);
END $gp$;`

const restoreSwapPrepareSchema = `
DO $gp$ DECLARE s record; BEGIN
 SELECT * INTO s FROM pg_temp.restore_swap_scope;
 IF (s.phase = 'initializing' AND current_database() = @candidate@) IS NOT TRUE THEN
   RAISE EXCEPTION 'restore schema preparation identity mismatch';
 END IF;
 -- The restore role needs to restore objects and comments in the public schema.
 EXECUTE format('ALTER SCHEMA public OWNER TO %I', @role@);
 EXECUTE format('COMMENT ON DATABASE %I IS %L', @candidate@, s.plan || '|prepared');
END $gp$;`

const restoreSwapGrants = `
DO $gp$ DECLARE s record; recipient name; BEGIN
 SELECT * INTO s FROM pg_temp.restore_swap_scope;
 IF (s.phase IN ('prepared', 'granted') AND current_database() = @candidate@) IS NOT TRUE THEN
   RAISE EXCEPTION 'restore database grant identity mismatch';
 END IF;
 ALTER SCHEMA public OWNER TO pg_database_owner;
 FOR recipient IN SELECT rolname FROM pg_roles WHERE oid = ANY(s.grantees) ORDER BY oid LOOP
   EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', recipient);
   EXECUTE format('GRANT ALL ON ALL TABLES IN SCHEMA public TO %I', recipient);
   EXECUTE format('GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO %I', recipient);
   EXECUTE format('GRANT ALL ON ALL FUNCTIONS IN SCHEMA public TO %I', recipient);
   EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT ALL ON TABLES TO %I',
                  @role@, recipient);
   EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT ALL ON SEQUENCES TO %I',
                  @role@, recipient);
 END LOOP;
 EXECUTE format('COMMENT ON DATABASE %I IS %L', @candidate@, s.plan || '|granted');
END $gp$;`

const restoreSwapRequireClean = `
DO $gp$ BEGIN
 IF (SELECT phase FROM pg_temp.restore_swap_scope) IS DISTINCT FROM 'clean' THEN
   RAISE EXCEPTION 'restore database cleanup verification failed';
 END IF;
END $gp$;`

const restoreSwapPromote = `
DO $gp$ DECLARE s record; recipient name; BEGIN
 SELECT * INTO s FROM pg_temp.restore_swap_scope;
 IF s.phase IN ('promoted', 'clean') THEN RETURN; END IF;
 IF s.phase IS DISTINCT FROM 'granted' THEN
   RAISE EXCEPTION 'restore database promotion identity mismatch';
 END IF;
 IF EXISTS (SELECT FROM pg_stat_activity WHERE datid IN (s.live_oid, s.candidate_oid))
    OR EXISTS (SELECT FROM pg_prepared_xacts WHERE database IN (@live@, @candidate@)) THEN
   RAISE EXCEPTION 'restore database has active or prepared transactions';
 END IF;
 -- Renaming each database takes its exclusive object lock and rechecks users.
 EXECUTE format('ALTER DATABASE %I ALLOW_CONNECTIONS false', @live@);
 EXECUTE format('ALTER DATABASE %I OWNER TO postgres', @live@);
 EXECUTE format('ALTER DATABASE %I RENAME TO %I', @live@, @prior@);
 EXECUTE format('COMMENT ON DATABASE %I IS %L', @prior@, s.plan || '|retired');
 EXECUTE format('REVOKE CREATE ON DATABASE %I FROM %I', @candidate@, @role@);
 EXECUTE format('ALTER DATABASE %I OWNER TO %I', @candidate@, @role@);
 EXECUTE format('ALTER DATABASE %I RENAME TO %I', @candidate@, @live@);
 FOR recipient IN SELECT rolname FROM pg_roles WHERE oid = ANY(s.grantees) ORDER BY oid LOOP
   EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', @live@, recipient);
 END LOOP;
 EXECUTE format('COMMENT ON DATABASE %I IS %L', @live@, s.plan || '|promoted');
 IF (SELECT phase FROM pg_temp.restore_swap_scope) IS DISTINCT FROM 'promoted' THEN
   RAISE EXCEPTION 'restored database access verification failed';
 END IF;
END $gp$;`

const restoreSwapRequirePromoted = `
DO $gp$ BEGIN
 IF (SELECT phase FROM pg_temp.restore_swap_scope) NOT IN ('promoted', 'clean')
    OR NOT EXISTS (SELECT FROM pg_temp.restore_swap_scope) THEN
   RAISE EXCEPTION 'restore database cleanup identity mismatch';
 END IF;
END $gp$;`
