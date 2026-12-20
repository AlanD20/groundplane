package composehelper

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresRecoveryCatalogPreservesUnclassifiedDatabaseAndRoles(t *testing.T) {
	input, catalog := postgresRecoveryCatalogFixture()
	inspections := 0
	queries := 0
	got, err := readPostgresRecoveryCatalog(input, func() (PostgresDataIdentity, error) {
		inspections++
		return PostgresDataIdentity{Device: 1, Inode: 2}, nil
	}, func(query string) ([]byte, error) {
		queries++
		if query == postgresRecoveryCatalogSnapshotSQL {
			return json.Marshal(catalog)
		}
		return json.Marshal(catalog.Primary)
	}, func() time.Time { return catalog.Primary.PostmasterStartedAt.Add(time.Second) })
	if err != nil {
		t.Fatal(err)
	}
	if inspections != 2 || queries != 3 || got.Catalog.Databases[1].Name != "independent finance" ||
		got.Catalog.Roles[1].Name != "Outside operator" || got.Catalog.Memberships[0].Member != 19 {
		t.Fatalf("catalog changed or observation was not bracketed: %+v", got)
	}
	original, err := got.Catalog.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	got.Catalog.Databases[1].Name = "new database"
	renamed, err := got.Catalog.SHA256()
	if err != nil || renamed == original {
		t.Fatalf("unclassified database not bound: %v", err)
	}
}

func TestPostgresRecoveryCatalogRefusesChangedIncarnation(t *testing.T) {
	for _, mode := range []string{"postmaster", "docker", "storage", "catalog-membership"} {
		t.Run(mode, func(t *testing.T) {
			input, catalog := postgresRecoveryCatalogFixture()
			inspections := 0
			identities := 0
			_, err := readPostgresRecoveryCatalog(input, func() (PostgresDataIdentity, error) {
				inspections++
				if inspections == 2 {
					switch mode {
					case "docker":
						return PostgresDataIdentity{}, errors.New("docker started-at changed")
					case "storage":
						return PostgresDataIdentity{Device: 1, Inode: 3}, nil
					}
				}
				return PostgresDataIdentity{Device: 1, Inode: 2}, nil
			}, func(query string) ([]byte, error) {
				if query == postgresRecoveryCatalogSnapshotSQL {
					if mode == "catalog-membership" {
						catalog.Memberships[0].Member = 20
					}
					return json.Marshal(catalog)
				}
				identities++
				primary := catalog.Primary
				if identities == 2 && mode == "postmaster" {
					primary.PostmasterStartedAt = primary.PostmasterStartedAt.Add(time.Microsecond)
				}
				return json.Marshal(primary)
			}, func() time.Time { return catalog.Primary.PostmasterStartedAt.Add(time.Second) })
			if err == nil {
				t.Fatal("accepted a changed or incomplete primary observation")
			}
		})
	}
}

func postgresRecoveryCatalogFixture() (PostgresRecoveryCatalogInput, postgres16protocol.RecoveryCatalog) {
	started := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	return PostgresRecoveryCatalogInput{
			PostgresRecoveryCatalogTarget: executionplan.PostgresRecoveryCatalogTarget{
				Predecessor: backingchange.DirectPredecessor{
					Target: backingchange.FenceTarget{StartedAt: started},
				},
			},
		}, postgres16protocol.RecoveryCatalog{
			Primary: postgres16protocol.RecoveryCatalogPrimary{
				ServerVersion: "16.13", SystemID: "7516445958384335921", PostmasterStartedAt: started.Add(time.Second),
			},
			Databases: []postgres16protocol.RecoveryCatalogDatabase{
				{
					OID:         5,
					Name:        "postgres",
					Owner:       10,
					AllowsLogin: true,
					ACL:         []postgres16protocol.RecoveryCatalogGrant{},
				},
				{
					OID:         101,
					Name:        "independent finance",
					Owner:       19,
					AllowsLogin: true,
					ACL:         []postgres16protocol.RecoveryCatalogGrant{},
				},
			},
			Roles: []postgres16protocol.RecoveryCatalogRole{
				{OID: 10, Name: "postgres", Login: true, Superuser: true},
				{OID: 19, Name: "Outside operator", Inherits: true},
			},
			Memberships: []postgres16protocol.RecoveryCatalogMembership{{OID: 100, Role: 10, Member: 19, Grantor: 10}},
		}
}
