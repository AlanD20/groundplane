package composehelper

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

func TestPostgresReplicationTLSBindsCredentialsToAttemptAndPrivateAddresses(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	scope, source, standby := input.Scope, input.SourceAddress, input.StandbyAddress
	at := scope.Attempt.StartedAt.Add(time.Second)
	files, proof, err := GeneratePostgresReplicationTLS(scope, source, standby, at)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Clear()
	if proof.CASHA256 == proof.SourceSHA256 || proof.SourceSHA256 == proof.StandbySHA256 ||
		!proof.ExpiresAt.Equal(scope.Attempt.Deadline.Truncate(time.Second)) {
		t.Fatal("replication TLS proof lost its distinct identities or work deadline")
	}
	exact, err := InspectPostgresReplicationTLS(scope, source, standby, files, at.Add(time.Second))
	if err != nil || exact != proof {
		t.Fatalf("reopened protected TLS files differed from their proof: %v", err)
	}
	other, _, err := GeneratePostgresReplicationTLS(scope, source, standby, at)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Clear()
	for name, modify := range map[string]func(*PostgresReplicationTLSMaterial){
		"unrelated CA":  func(value *PostgresReplicationTLSMaterial) { value.CA = other.CA },
		"unrelated key": func(value *PostgresReplicationTLSMaterial) { value.SourceKey = other.SourceKey },
		"reversed purpose": func(value *PostgresReplicationTLSMaterial) {
			value.StandbyCertificate, value.StandbyKey = files.SourceCertificate, files.SourceKey
		},
		"extra key": func(value *PostgresReplicationTLSMaterial) {
			value.StandbyKey = bytes.Join([][]byte{files.StandbyKey, files.StandbyKey}, nil)
			t.Cleanup(func() { clear(value.StandbyKey) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := files
			modify(&changed)
			if _, err := InspectPostgresReplicationTLS(scope, source, standby, changed, at); err == nil {
				t.Fatal("accepted different protected material")
			}
		})
	}
	if _, err := InspectPostgresReplicationTLS(scope, netip.MustParseAddr("10.55.0.17"), standby, files, at); err == nil {
		t.Fatal("accepted a certificate for a different source address")
	}
	changed := scope
	changed.SlotNonce = [16]byte{89}
	if _, err := InspectPostgresReplicationTLS(changed, source, standby, files, at); err == nil {
		t.Fatal("accepted a client certificate for a different reserved slot role")
	}
	if _, err := InspectPostgresReplicationTLS(scope, source, standby, files, proof.ExpiresAt); err == nil {
		t.Fatal("accepted credentials beyond the approved attempt")
	}
	sourceKey, standbyKey := files.SourceKey, files.StandbyKey
	files.Clear()
	if len(bytes.Trim(sourceKey, "\x00")) != 0 || len(bytes.Trim(standbyKey, "\x00")) != 0 {
		t.Fatal("private key buffers survived clearing")
	}
}
