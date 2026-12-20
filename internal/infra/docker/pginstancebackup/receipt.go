package pginstancebackup

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	CatalogReceiptName = ".groundplane-postgres16-observation.json"
	catalogReceiptPath = stageDirectory + "/" + CatalogReceiptName
	catalogReceiptSize = 256
	writerShellName    = "gp-postgres16-instance-writer"
)

// Every executable, option, argument path, and query is fixed here. The two
// positional arguments come from validated source/tool observations. They are
// compared as data and never interpreted as shell instructions.
var writerScript = `
catalog() {
    ` + toolDirectory + `/psql --host=` + socketDirectory + ` --username=postgres --dbname=postgres --no-password --no-psqlrc --quiet --tuples-only --no-align --set=ON_ERROR_STOP=1 --command ` + quoteShellLiteral(instanceCatalogQuery) + `
}
umask 077
set -C
before="$(catalog)"
[ "$before" = "$1" ]
version="$(` + toolDirectory + `/pg_basebackup --version)"
case "$version" in
    'pg_basebackup (PostgreSQL) '*) ;;
    *) exit 1 ;;
esac
version="${version#pg_basebackup (PostgreSQL) }"
version="${version%% *}"
[ "$version" = "$2" ]
` + toolDirectory + `/pg_basebackup --host=` + socketDirectory + ` --username=postgres --no-password --pgdata=` + clusterDirectory + ` --format=plain --wal-method=stream --manifest-checksums=SHA256
after="$(catalog)"
[ "$before" = "$after" ]
tab="$(printf '\t')"
server="${before%%"$tab"*}"
digest="${before#*"$tab"}"
digest="${digest%%"$tab"*}"
printf '{"source_server_version":"%s","backup_tool_version":"%s","catalog_inventory_sha256":"%s"}\n' "$server" "$version" "$digest" > '` + catalogReceiptPath + `'
exec /bin/fsync '` + catalogReceiptPath + `' '` + stageDirectory + `'
`

const readReceiptScript = `
[ -f '` + catalogReceiptPath + `' ]
[ ! -L '` + catalogReceiptPath + `' ]
exec /bin/cat '` + catalogReceiptPath + `'
`

type catalogReceipt struct {
	SourceVersion string `json:"source_server_version"`
	ToolVersion   string `json:"backup_tool_version"`
	Digest        string `json:"catalog_inventory_sha256"`
}

func (executor *Executor) readCatalogReceipt(ctx context.Context, stage Stage) (CatalogEvidence, error) {
	value, err := executor.runTool(ctx, stage, "receipt", "", toolboxMountStageRead, "sh", "-ec", readReceiptScript)
	if err != nil {
		return CatalogEvidence{}, err
	}
	defer clear(value)
	return parseCatalogReceipt(value)
}

func parseCatalogReceipt(value []byte) (CatalogEvidence, error) {
	var receipt catalogReceipt
	if len(value) == 0 || len(value) > catalogReceiptSize || value[len(value)-1] != '\n' ||
		json.Unmarshal(value, &receipt) != nil {
		return CatalogEvidence{}, errs.New(
			errs.KindStateConflict,
			"postgres instance catalog receipt is missing or invalid",
		)
	}
	canonical, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(canonical, value[:len(value)-1]) {
		return CatalogEvidence{}, errs.New(errs.KindStateConflict, "postgres instance catalog receipt is not canonical")
	}
	return catalogEvidence(receipt.SourceVersion, receipt.ToolVersion, receipt.Digest)
}

func quoteShellLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}
