//go:build linux

package composehelper

import (
	"bytes"
	"context"
	"crypto/x509"
	"slices"
)

func confirmInterruptedPostgresStandbyAccessFiles(
	ctx context.Context,
	input PostgresReplicationStandbyInterruptionInput,
) error {
	standby, placement := input.Bridge.Standby, input.Create.Preflight.Placement
	recipe, err := RenderPostgresStandbyAccessRecipe(standby.Scope, standby.SourceAddress, standby.StandbyAddress)
	if err != nil || recipe.SHA256 != input.TLS.RecipeSHA256 {
		return invalidReplicationProbe()
	}
	bridge := PostgresReplicationPrivateBridgeObservation{network: standby.Network, networkID: standby.NetworkID,
		sourceEndpointID: standby.SourceEndpointID, sourceAddress: standby.SourceAddress, standbyAddress: standby.StandbyAddress}
	config := [][]byte{[]byte(recipe.StandbyPostgresConf), []byte(recipe.StandbyHBA), []byte(recipe.StandbyIdent)}
	reference, err := postgresReplicationAccessReference(standby.Scope.Attempt, bridge, "standby", config, input.TLS)
	if err != nil || reference != placement.StandbyConfig {
		return invalidReplicationProbe()
	}
	dir, err := openPostgresReplicationStage(input.Storage.AccessStage, 70, 70)
	if err != nil {
		return err
	}
	defer dir.Close()
	names := []string{"postgresql.conf", "pg_hba.conf", "pg_ident.conf", "source-ca.crt", "client.crt", "client.key"}
	found, err := dir.Readdirnames(len(names) + 1)
	if err != nil || len(found) != len(names) {
		return invalidReplicationProbe()
	}
	var files [6][]byte
	defer func() {
		for _, raw := range files {
			clear(raw)
		}
	}()
	for index, name := range names {
		if !slices.Contains(found, name) || ctx.Err() != nil {
			return invalidReplicationProbe()
		}
		files[index], err = readPostgresReplicationOwnedFile(dir, name, 70, 70, false)
		if err != nil || index < len(config) && !bytes.Equal(files[index], config[index]) {
			return invalidReplicationProbe()
		}
	}
	ca := parsePostgresReplicationCertificate(files[3])
	if ca == nil || !ca.IsCA || postgresReplicationCertificateSHA(ca) != input.TLS.CASHA256 ||
		!ca.NotAfter.Equal(input.TLS.ExpiresAt) {
		return invalidReplicationProbe()
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	// This verifies the retained pair against its original admission time.
	// An expired TLS credential cannot turn existing Docker custody into absence.
	cert, err := openPostgresReplicationTLSLeaf(
		files[4],
		files[5],
		ca,
		roots,
		input.Create.Preflight.ObservedAt,
		x509.ExtKeyUsageClientAuth,
		"",
	)
	if err != nil || cert.Subject.CommonName != recipe.Role ||
		postgresReplicationCertificateSHA(cert) != input.TLS.StandbySHA256 {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}
