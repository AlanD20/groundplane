package pginstancebackup

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type logicalDatabaseSettings struct {
	Encoding  string
	Provider  string
	Collate   string
	CType     string
	ICULocale string
	ICURules  string
}

// PostgreSQL 16 custom archives always include a DATABASE entry. Select only
// that entry from the authenticated file. Listing it inside the container
// keeps arbitrary sized table inventories out of the Agent's stdout buffer.
const logicalDatabaseTOC = `
set -o pipefail
/usr/local/bin/pg_restore --list --create --no-password "$1" |
  /bin/busybox awk '$2 == "1262" && $4 == "DATABASE" && $5 == "-" { sub(/;$/, "", $1); print $1 }'
`

func (executor *Executor) readLogicalDatabaseSettings(ctx context.Context, request RestoreCandidateRequest,
	container, database string,
) (logicalDatabaseSettings, error) {
	var zero logicalDatabaseSettings
	listing, err := executor.docker(
		ctx,
		request.Timeout,
		"select logical restore database metadata",
		"container",
		"exec",
		"--user=70:70",
		container,
		"/bin/sh",
		"-ec",
		logicalDatabaseTOC,
		"gp-postgres16-logical-database-toc",
		logicalRestoreDump,
	)
	if err != nil {
		return zero, err
	}
	id := strings.TrimSpace(string(listing))
	clear(listing)
	parsed, err := strconv.ParseUint(id, 10, 31)
	if err != nil || parsed == 0 || strconv.FormatUint(parsed, 10) != id {
		return zero, unavailableLogicalDatabaseSettings()
	}
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: []string{"--host=" + localDockerSocket, "container", "exec", "--interactive", "--user=70:70",
			container, "/usr/local/bin/pg_restore", "--create", "--schema-only", "--use-list=/dev/stdin", "--file=-",
			"--no-owner", "--no-acl", "--no-comments", "--no-tablespaces", "--no-password", logicalRestoreDump},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: []byte(id + "\n"), Timeout: request.Timeout, CaptureLimitBytes: 32 << 10,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if err != nil || result.ExitCode != 0 {
		return zero, unavailableLogicalDatabaseSettings()
	}
	return parseLogicalDatabaseSettings(string(result.Stdout), database)
}

// Only the generated PostgreSQL 16 DATABASE definition is recognized. All
// extracted string values become arguments of a newly built closed CREATE
// statement. No archive SQL or psql meta-command reaches the administrator.
const logicalArchiveLiteral = `E?'(?:[^'\\]|''|\\\\)*'`

var logicalDatabaseDefinition = regexp.MustCompile(
	`(?m)^CREATE DATABASE ("[A-Za-z0-9._-]+"|[a-z_][a-z0-9_]*) WITH TEMPLATE = template0 ENCODING = (` + logicalArchiveLiteral +
		`) LOCALE_PROVIDER = (libc|icu)(?: LOCALE = (` + logicalArchiveLiteral + `)| LC_COLLATE = (` + logicalArchiveLiteral + `) LC_CTYPE = (` + logicalArchiveLiteral +
		`))(?: ICU_LOCALE = (` + logicalArchiveLiteral + `))?(?: ICU_RULES = (` + logicalArchiveLiteral + `))?;$`,
)

func parseLogicalDatabaseSettings(script, expected string) (logicalDatabaseSettings, error) {
	var zero logicalDatabaseSettings
	if !utf8.ValidString(script) || strings.ContainsRune(script, 0) ||
		strings.Count("\n"+script, "\nCREATE DATABASE ") != 1 {
		return zero, unavailableLogicalDatabaseSettings()
	}
	matches := logicalDatabaseDefinition.FindAllStringSubmatch(script, 2)
	if len(matches) != 1 || strings.Trim(matches[0][1], `"`) != expected {
		return zero, unavailableLogicalDatabaseSettings()
	}
	row := matches[0]
	standard := strings.Contains(script, "\nSET standard_conforming_strings = on;\n")
	encoding, validEncoding := decodeLogicalArchiveLiteral(row[2], standard)
	locale, validLocale := decodeLogicalArchiveLiteral(row[4], standard)
	collate, validCollate := decodeLogicalArchiveLiteral(row[5], standard)
	ctype, validCType := decodeLogicalArchiveLiteral(row[6], standard)
	icu, validICU := decodeLogicalArchiveLiteral(row[7], standard)
	rules, validRules := decodeLogicalArchiveLiteral(row[8], standard)
	if !validEncoding || !validLocale || !validCollate || !validCType || !validICU || !validRules {
		return zero, unavailableLogicalDatabaseSettings()
	}
	if locale != "" {
		collate, ctype = locale, locale
	}
	provider := row[3]
	if encoding == "" || len(encoding) > 63 || collate == "" || len(collate) > 1024 || ctype == "" ||
		len(ctype) > 1024 ||
		len(icu) > 1024 ||
		len(rules) > 16<<10 ||
		(provider == "icu") != (icu != "") ||
		(provider == "libc" && rules != "") {
		return zero, unavailableLogicalDatabaseSettings()
	}
	return logicalDatabaseSettings{
		Encoding:  encoding,
		Provider:  provider,
		Collate:   collate,
		CType:     ctype,
		ICULocale: icu,
		ICURules:  rules,
	}, nil
}

func decodeLogicalArchiveLiteral(literal string, standard bool) (string, bool) {
	if literal == "" {
		return "", true
	}
	if strings.HasPrefix(literal, "E'") {
		standard = false
		literal = literal[1:]
	}
	content := literal[1 : len(literal)-1]
	if strings.Contains(content, "\\") {
		if standard {
			return "", false
		}
		content = strings.ReplaceAll(content, `\\`, `\`)
	}
	return strings.ReplaceAll(content, "''", "'"), true
}

func (settings logicalDatabaseSettings) createSQL() string {
	value := "SET standard_conforming_strings = on;\n" +
		`CREATE DATABASE :"database" OWNER :"role" TEMPLATE template0 ENCODING ` + logicalDatabaseSQLLiteral(settings.Encoding) +
		" LOCALE_PROVIDER " + settings.Provider + " LC_COLLATE " + logicalDatabaseSQLLiteral(settings.Collate) +
		" LC_CTYPE " + logicalDatabaseSQLLiteral(settings.CType)
	if settings.Provider == "icu" {
		value += " ICU_LOCALE " + logicalDatabaseSQLLiteral(settings.ICULocale)
		if settings.ICURules != "" {
			value += " ICU_RULES " + logicalDatabaseSQLLiteral(settings.ICURules)
		}
	}
	return value + ";\n"
}

func (settings logicalDatabaseSettings) verifySQL() string {
	// PostgreSQL 16 stores libc as 'c' and ICU as 'i' in pg_database.datlocprovider.
	provider := map[string]string{"libc": "c", "icu": "i"}[settings.Provider]
	return "SET standard_conforming_strings = on;\n" + strings.NewReplacer("__encoding__", logicalDatabaseSQLLiteral(settings.Encoding),
		"__provider__", logicalDatabaseSQLLiteral(provider), "__collate__", logicalDatabaseSQLLiteral(settings.Collate),
		"__ctype__", logicalDatabaseSQLLiteral(settings.CType), "__icu_locale__", logicalDatabaseSQLLiteral(settings.ICULocale),
		"__icu_rules__", logicalDatabaseSQLLiteral(settings.ICURules)).
		Replace(verifyLogicalDatabaseSQL)
}

func logicalDatabaseSQLLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func unavailableLogicalDatabaseSettings() error {
	return errs.New(
		errs.KindStateConflict,
		"private PostgreSQL logical restore cannot prove the archived database encoding and locale",
	)
}
