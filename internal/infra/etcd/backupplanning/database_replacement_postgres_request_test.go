package backupplanning

import (
	"bytes"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestDatabaseReplacementPostgresCatalogExchange(t *testing.T) {
	root, request, target, catalog := postgresReplacementFixture(t)
	wire, err := (PostgresDatabaseReplacementCatalogRequest{
		ReadRevision: request.ReadRevision, Authority: request.Authority, Target: target,
	}).Encode(root)
	if err != nil {
		t.Fatal(err)
	}
	received, err := executionplan.OpenPostgresRecoveryCatalogRequest(wire, target.Predecessor.HostID, root)
	if err != nil || received.Target != target || received.ReadRevision != request.ReadRevision ||
		received.RuntimeSHA256.String() != request.Authority.RuntimeSHA256 || received.IntentRevision != request.Authority.IntentRevision ||
		received.IntentSHA256.String() != request.Authority.IntentSHA256 {
		t.Fatalf("mismatched durable request authority: %+v %v", received, err)
	}
	for _, invalid := range []struct{ host, volumeRoot string }{
		{host: ids.New(ids.KindHost), volumeRoot: root},
		{host: target.Predecessor.HostID, volumeRoot: "/different/storage"},
	} {
		if _, err := executionplan.OpenPostgresRecoveryCatalogRequest(wire, invalid.host, invalid.volumeRoot); err == nil {
			t.Fatal("foreign host or storage root opened the catalog request")
		}
	}
	if err := executionplan.ValidatePostgresRecoveryCatalogRequest(wire); err != nil {
		t.Fatal(err)
	}
	requestID := ids.NewULID()
	storage := change.PostgresStorageIdentity{Device: 1, Inode: 2}
	response, err := executionplan.EncodePostgresRecoveryCatalogResult(requestID, wire,
		executionplan.PostgresRecoveryCatalogObservation{Target: target, Storage: storage, Catalog: catalog})
	if err != nil {
		t.Fatal(err)
	}
	observation, err := executionplan.OpenPostgresRecoveryCatalogResult(requestID, wire, response)
	if err != nil || observation.Target != target || observation.Storage != storage ||
		len(
			observation.Catalog.Databases,
		) != len(
			catalog.Databases,
		) || observation.Catalog.Databases[4].Name != "Outside assets" {
		t.Fatalf("catalog did not survive exact exchange: %+v %v", observation, err)
	}
	if _, err := executionplan.OpenPostgresRecoveryCatalogResult(ids.NewULID(), wire, response); err == nil {
		t.Fatal("catalog replay accepted against another request ID")
	}
	alternate := proto.CloneOf(wire)
	alternate.IntentRevision++
	if _, err := executionplan.OpenPostgresRecoveryCatalogResult(requestID, alternate, response); err == nil {
		t.Fatal("catalog replay accepted against a different intent generation")
	}
	damaged := proto.CloneOf(response)
	damaged.Catalog = bytes.Replace(
		damaged.Catalog,
		[]byte(`"name":"Outside assets"`),
		[]byte(`"name":"Outside assets","password":"ignored"`),
		1,
	)
	if _, err := executionplan.OpenPostgresRecoveryCatalogResult(requestID, wire, damaged); err == nil {
		t.Fatal("unexpected catalog field accepted as a canonical reply")
	}
}

func TestDatabaseReplacementPostgresCatalogUnavailableIsNeverEvidence(t *testing.T) {
	root, request, target, _ := postgresReplacementFixture(t)
	wire, err := (PostgresDatabaseReplacementCatalogRequest{
		ReadRevision: request.ReadRevision, Authority: request.Authority, Target: target,
	}).Encode(root)
	if err != nil {
		t.Fatal(err)
	}
	requestID := ids.NewULID()
	result, err := executionplan.UnavailablePostgresRecoveryCatalogResult(requestID, wire)
	if err != nil || executionplan.ValidatePostgresRecoveryCatalogResult(requestID, wire, result) != nil {
		t.Fatalf("canonical unavailable reply rejected: %v", err)
	}
	_, err = executionplan.OpenPostgresRecoveryCatalogResult(requestID, wire, result)
	if kind, _ := errs.KindOf(err); kind != errs.KindRequestUnavailable {
		t.Fatalf("unavailability did not reject observation: %v", err)
	}
	extra := proto.CloneOf(result)
	extra.DataInode = 1
	if err := executionplan.ValidatePostgresRecoveryCatalogResult(requestID, wire, extra); err == nil {
		t.Fatal("mixed unavailable and storage evidence accepted")
	}
	if err := executionplan.ValidatePostgresRecoveryCatalogRequest(&agentpb.ObservePostgresRecoveryCatalog{
		Predecessor: make([]byte, executionplan.MaximumPostgresRecoveryCatalogRequestBytes+1),
	}); err == nil {
		t.Fatal("oversized request reached the observer")
	}
}
