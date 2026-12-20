package mysqlinstancebackup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// BAK-22: the tool must not produce catalog evidence for an interrupted dump,
// and evidence must change if either the schema inventory or the grants change.
func TestCatalogEvidenceBindsCompletedMetadataAndGrants(t *testing.T) {
	dump := t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dump, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commands := runner.New(nil)
	digest := func() (string, error) {
		result, err := commands.Run(context.Background(), runner.RunCmdOpts{
			Name: "/bin/sh", Args: []string{"-ec", toolCatalogDigest + `catalog_digest "$1"`, "catalog-fixture", dump},
			CaptureLimitBytes: 512, Timeout: 5 * time.Second,
		})
		return strings.TrimSpace(string(result.Stdout)), err
	}
	write("@.json", `{"schemas":["reporting"],"users":["report_reader"]}`)
	write("@.users.sql", "GRANT SELECT ON reporting.* TO report_reader;\n")
	if result, err := digest(); err == nil || result != "" {
		t.Fatal("an incomplete dump produced a catalog digest")
	}
	write("@.done.json", `{"end":"complete"}`)
	original, err := digest()
	if err != nil || !validCatalogDigest(original) {
		t.Fatalf("complete metadata failed to yield the sanitized SHA-256: %v", err)
	}
	write("@.users.sql", "GRANT INSERT ON reporting.* TO report_reader;\n")
	changedGrants, err := digest()
	if err != nil || !validCatalogDigest(changedGrants) || changedGrants == original {
		t.Fatalf("a changed grant did not change the catalog evidence: %v", err)
	}
	write("@.users.sql", "GRANT SELECT ON reporting.* TO report_reader;\n")
	write("@.json", `{"schemas":["other_schema"],"users":["report_reader"]}`)
	changedSchema, err := digest()
	if err != nil || !validCatalogDigest(changedSchema) || changedSchema == original {
		t.Fatalf("changed schema metadata did not change the evidence: %v", err)
	}
	accounts := filepath.Join(dump, "@.users.sql")
	if err := os.Remove(accounts); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("@.json", accounts); err != nil {
		t.Fatal(err)
	}
	if result, err := digest(); err == nil || result != "" {
		t.Fatal("a substituted account metadata symlink produced a catalog digest")
	}
}
