package mysqlinstancebackup

import (
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func helperName(request Request) string {
	return "gp-mysql-instance-" + request.AttemptID
}

func helperOptions(request Request, digest string) client.ContainerCreateOptions {
	return client.ContainerCreateOptions{
		Name: helperName(request),
		Config: &container.Config{
			Image:      request.ToolImageID,
			Entrypoint: []string{"/bin/sh", "-ec"},
			Cmd:        []string{toolLauncher, "groundplane-mysql-instance", string(request.Operation), toolScript},
			User:       "65532:65532",
			WorkingDir: "/",
			Env: []string{
				"HOME=/run/gp-mysql",
				"MYSQLSH_USER_CONFIG_HOME=/run/gp-mysql",
				"TMPDIR=/run/gp-mysql",
			},
			AttachStdin: true,
			OpenStdin:   true,
			StdinOnce:   true,
			Labels: map[string]string{
				managedLabel:     "true",
				kindLabel:        helperKind,
				StagingTaskLabel: request.TaskID,
				requestLabel:     digest,
			},
		},
		HostConfig: &container.HostConfig{
			NetworkMode:    container.NetworkMode("container:" + request.Runtime.ContainerID),
			RestartPolicy:  container.RestartPolicy{Name: container.RestartPolicyDisabled},
			ReadonlyRootfs: true,
			CapDrop:        []string{"ALL"},
			SecurityOpt:    []string{"no-new-privileges"},
			LogConfig:      container.LogConfig{Type: "none"},
			Tmpfs: map[string]string{
				"/run/gp-mysql": "rw,noexec,nosuid,nodev,size=64m,mode=0700,uid=65532,gid=65532",
			},
			Mounts: []mount.Mount{{
				Type: mount.TypeVolume, Source: request.StagingVolume, Target: archiveRoot,
				ReadOnly: request.Operation == Restore, VolumeOptions: &mount.VolumeOptions{NoCopy: true},
			}},
		},
	}
}

// The pinned Shell writes schema and account inventory in @.json and adds
// account, role, and grant definitions to @.users.sql. The completion file is
// required before hashing those exact metadata bytes.
const toolCatalogDigest = `
catalog_digest() (
    test -d "$1" && test ! -L "$1" || exit 65
    cd "$1" || exit 65
    for member in '@.json' '@.users.sql' '@.done.json'; do
        test -f "$member" && test ! -L "$member" && test -s "$member" || exit 65
    done
    manifest=$(sha256sum -- '@.json') || exit 65
    accounts=$(sha256sum -- '@.users.sql') || exit 65
    digest=$(printf '%s\n' 'groundplane mysql-shell instance catalog v1' "$manifest" "$accounts" | sha256sum) || exit 65
    digest=${digest%% *}
    printf '%s\n' "$digest" | grep -Ex '[0-9a-f]{64}'
)
`

const toolLauncher = `
exec >/dev/null 2>&1
umask 077
case "$1" in capture|restore) ;; *) exit 64 ;; esac
` + toolCatalogDigest + `
export GP_MYSQL_INSTANCE_OPERATION="$1"
GP_MYSQL_INSTANCE_TOOL_VERSION=$(mysqlsh --no-defaults --version | awk '($1 == "mysqlsh" || $1 == "/usr/bin/mysqlsh") && $2 == "Ver" {print $3}')
printf '%s\n' "$GP_MYSQL_INSTANCE_TOOL_VERSION" | grep -Eq '^8\.4\.[0-9]+([+._a-zA-Z0-9-]+)?$'
export GP_MYSQL_INSTANCE_TOOL_VERSION
cat >/run/gp-mysql/input.json
printf '%s\n' "$2" >/run/gp-mysql/instance.js
trap 'rm -f /run/gp-mysql/input.json /run/gp-mysql/instance.js /run/gp-mysql/shell-output' EXIT
if test "$1" = capture; then
    result=/groundplane-stage/` + ObservationName + `
    test ! -e "$result" && test ! -L "$result"
    mysqlsh --no-defaults --js --no-wizard --quiet-start=2 --log-level=none --file=/run/gp-mysql/instance.js >/run/gp-mysql/shell-output
    observed=$(tail -n 1 /run/gp-mysql/shell-output)
    case "$observed" in \{*\}) ;; *) exit 65 ;; esac
    inventory=$(catalog_digest /groundplane-stage/dump)
    (set -C; printf '%s,"catalog_inventory_sha256":"%s"}\n' "${observed%?}" "$inventory" >"$result")
else
    GP_MYSQL_INSTANCE_CATALOG_SHA256=$(catalog_digest /groundplane-stage/dump)
    export GP_MYSQL_INSTANCE_CATALOG_SHA256
    mysqlsh --no-defaults --js --no-wizard --quiet-start=2 --log-level=none --file=/run/gp-mysql/instance.js
fi
`

// Tool output is deliberately discarded. Shell diagnostics can contain server
// text, account details, paths, or credentials. The caller observes the bounded
// exit outcome and validates the produced archive independently.
const toolScript = `
const input = JSON.parse(os.loadTextFile("/run/gp-mysql/input.json"));
const mode = os.getenv("GP_MYSQL_INSTANCE_OPERATION");
const path = "/groundplane-stage/dump";
const systemSchemas = ["mysql", "information_schema", "performance_schema", "sys", "ndbinfo"];
const protectedUsers = Array.from(new Set(["root", "mysql.sys", "mysql.session", "mysql.infoschema", "mysqlxsys"]
                                         .concat(input.excludedUsers)));
shell.options.set("credentialStore.helper", "<disabled>");
const current = shell.connect({scheme: "mysql", host: "127.0.0.1", port: 3306,
                               user: input.user, password: input.password, "connect-timeout": 5000, "ssl-mode": "REQUIRED"});
const observed = current.runSql("SELECT VERSION(), @@server_uuid, @@event_scheduler, @@local_infile").fetchOne();
if (!/^8\.4\.[0-9]+/.test(observed[0]) || observed[1] !== input.uuid) {
    throw new Error("MySQL runtime identity differs from the accepted execution");
}
function catalogNames(directory) {
    const meta = JSON.parse(os.loadTextFile(directory + "/@.json"));
    function names(values) {
        if (!Array.isArray(values) || !values.every(value => typeof value === "string" && value.length > 0) ||
            new Set(values).size !== values.length) {
            throw new Error("MySQL catalog inventory metadata is invalid");
        }
        return values.slice().sort();
    }
    return JSON.stringify([names(meta.schemas), names(meta.users)]);
}
function accountDefinitions(directory) {
    const sql = os.loadTextFile(directory + "/@.users.sql");
    const marker = "--\n-- Dumping user accounts\n--\n\n";
    const boundary = sql.indexOf(marker);
    if (boundary < 0 || !sql.slice(0, boundary).split("\n").every(line => line === "" || line.startsWith("--"))) {
        throw new Error("MySQL account dump header differs from the supported format");
    }
    const definitions = sql.slice(boundary + marker.length);
    if (/^--\s*(GRANT|REVOKE|SET DEFAULT ROLE|CREATE (USER|ROLE)|ALTER USER)\b/im.test(definitions)) {
        throw new Error("MySQL account dump contains inactive statements that require separate review");
    }
    return definitions;
}
if (mode === "capture") {
    const unsupported = current.runSql(
        "SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_TYPE = 'BASE TABLE' " +
        "AND TABLE_SCHEMA NOT IN ('mysql','information_schema','performance_schema','sys','ndbinfo') " +
        "AND (ENGINE IS NULL OR ENGINE <> 'InnoDB')").fetchOne();
    if (Number(unsupported[0]) !== 0) {
        throw new Error("consistent online capture requires transactional tables");
    }
    util.dumpInstance(path, {consistent: true, skipConsistencyChecks: false, checksum: true,
                            users: true, routines: true, triggers: true, events: true,
                            excludeSchemas: systemSchemas, excludeUsers: protectedUsers, showProgress: false});
    print(JSON.stringify({server_uuid: observed[1], source_server_version: observed[0],
                          backup_tool_version: os.getenv("GP_MYSQL_INSTANCE_TOOL_VERSION")}));
} else if (mode === "restore") {
    if (os.getenv("GP_MYSQL_INSTANCE_CATALOG_SHA256") !== input.expected_catalog_inventory_sha256) {
        throw new Error("MySQL source catalog differs from the selected recovery point");
    }
    const existing = current.runSql(
        "SELECT COUNT(*) FROM information_schema.schemata " +
        "WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys','ndbinfo')").fetchOne();
    if (Number(existing[0]) !== 0 || !["OFF", "DISABLED"].includes(String(observed[2])) || Number(observed[3]) !== 1) {
        throw new Error("instance restore requires an empty candidate with scheduled execution disabled and local import enabled");
    }
    const expectedNames = catalogNames(path);
    const expectedAccounts = accountDefinitions(path);
    util.loadDump(path, {loadUsers: true, excludeUsers: protectedUsers, excludeSchemas: systemSchemas,
                         checksum: true, ignoreExistingObjects: false, ignoreVersion: false, handleGrantErrors: "abort",
                         progressFile: "", showProgress: false});
    const checkedPath = "/run/gp-mysql/verified-catalog";
    util.dumpInstance(checkedPath, {ddlOnly: true, consistent: true, skipConsistencyChecks: false,
                                   users: true, routines: true, triggers: true, events: true,
                                   excludeSchemas: systemSchemas, excludeUsers: protectedUsers, showProgress: false});
    if (catalogNames(checkedPath) !== expectedNames || accountDefinitions(checkedPath) !== expectedAccounts) {
        throw new Error("MySQL candidate catalog or account grants differ from the selected recovery point");
    }
} else {
    throw new Error("unknown MySQL instance backup operation");
}
`
