package composehelper

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationAccessFile struct {
	Name    string
	Mode    fs.FileMode
	Content []byte
}

// PostgresReplicationAccessFiles gives the local file owner the exact
// configuration and credentials to stage. The source HBA is a proposal
// separate from the live file. The owner must acquire install authority
// and compare the prior file before publishing or reloading it.
type PostgresReplicationAccessFiles struct {
	AttemptID             string
	SourceDirectory       string
	SourceFiles           []PostgresReplicationAccessFile
	StandbyFiles          []PostgresReplicationAccessFile
	PriorSourceHBASHA256  string
	PriorSourceAutoSHA256 string
	SourceConfig          workexecution.Input
	StandbyConfig         workexecution.Input
	TLS                   PostgresReplicationTLSProof
}

const (
	postgresReplicationHBA  = "pg_hba.conf"
	postgresReplicationAuto = "postgresql.auto.conf"
)

var postgresReplicationSourceTLSFiles = [3]string{"source-ca.crt", "server.crt", "server.key"}

// SourceManifest commits to the source files without exposing their contents.
func (files PostgresReplicationAccessFiles) SourceManifest() (backingchange.PostgresReplicationSourceFileManifest, error) {
	staged, err := files.sourceStagingFiles()
	if err != nil {
		return backingchange.PostgresReplicationSourceFileManifest{}, err
	}
	return postgresReplicationSourceManifest(files.PriorSourceHBASHA256, files.PriorSourceAutoSHA256, staged)
}

func (files PostgresReplicationAccessFiles) sourceStagingFiles() ([]PostgresReplicationAccessFile, error) {
	return postgresReplicationStagingFiles(
		PostgresReplicationAccessStaging{Directory: "gp-pg-source-access-" + strings.ToLower(files.AttemptID)},
		PostgresReplicationSourceAccess,
		files,
	)
}

func postgresReplicationSourceManifest(priorHBA, priorAuto string, staged []PostgresReplicationAccessFile) (
	backingchange.PostgresReplicationSourceFileManifest, error,
) {
	var zero backingchange.PostgresReplicationSourceFileManifest
	if len(staged) != 2+len(postgresReplicationSourceTLSFiles) || staged[0].Name != postgresReplicationHBA ||
		staged[1].Name != postgresReplicationAuto {
		return zero, invalidReplicationProbe()
	}
	manifest := backingchange.PostgresReplicationSourceFileManifest{
		PriorHBA: priorHBA, PriorAuto: priorAuto,
		NextHBA: postgresReplicationFileSHA(staged[0].Content), NextAuto: postgresReplicationFileSHA(staged[1].Content),
	}
	for index, name := range postgresReplicationSourceTLSFiles {
		if staged[index+2].Name != name {
			return zero, invalidReplicationProbe()
		}
		manifest.TLSFiles[index] = postgresReplicationFileSHA(staged[index+2].Content)
	}
	if err := manifest.Validate(); err != nil {
		return zero, err
	}
	return manifest, nil
}

func (files *PostgresReplicationAccessFiles) Clear() {
	for _, file := range files.SourceFiles {
		clear(file.Content)
	}
	for _, file := range files.StandbyFiles {
		clear(file.Content)
	}
	*files = PostgresReplicationAccessFiles{}
}

// CompilePostgresReplicationAccessFiles seals the planned files for an
// existing non-TLS source. Existing TLS remains outside this recipe's
// authority. No writes or PostgreSQL reloads occur here.
func CompilePostgresReplicationAccessFiles(
	scope PostgresReplicationSlotInput,
	bridge PostgresReplicationPrivateBridgeObservation,
	priorHBA, priorAuto []byte,
	sourceUsesTLS bool,
	material PostgresReplicationTLSMaterial,
	at time.Time,
) (PostgresReplicationAccessFiles, error) {
	var zero PostgresReplicationAccessFiles
	if sourceUsesTLS || len(priorHBA) == 0 || len(priorHBA) > 1024*1024 || bytes.ContainsRune(priorHBA, '\x00') ||
		priorAuto == nil || len(priorAuto) > 1024*1024 || bytes.ContainsRune(priorAuto, '\x00') ||
		bytes.HasPrefix(priorHBA, []byte{0xef, 0xbb, 0xbf}) ||
		bridge.attemptID != scope.Attempt.ID || bridge.plan != scope.Attempt.Input || bridge.original != scope.Source.Generation ||
		bridge.createdAt.IsZero() || bridge.observedAt.Before(bridge.createdAt) || bridge.observedAt.After(at) ||
		at.Sub(bridge.observedAt) > postgresPrivateBridgeObservationWindow ||
		!validReplicationDockerID(bridge.networkID) || !validReplicationDockerID(bridge.sourceEndpointID) {
		return zero, invalidReplicationProbe()
	}
	proof, err := InspectPostgresReplicationTLS(scope, bridge.sourceAddress, bridge.standbyAddress, material, at)
	if err != nil {
		return zero, err
	}
	recipe, err := RenderPostgresStandbyAccessRecipe(scope, bridge.sourceAddress, bridge.standbyAddress)
	if err != nil {
		return zero, err
	}
	sourceDirectory := postgresReplicationSourceDirectory(scope.Attempt.ID)
	sourceHBA := append([]byte(recipe.SourceHBAPrefix), priorHBA...)
	sourceAuto := append(
		bytes.Clone(priorAuto),
		[]byte("\nssl = on\nssl_cert_file = '"+sourceDirectory+"/server.crt'\nssl_key_file = '"+
			sourceDirectory+"/server.key'\nssl_ca_file = '"+sourceDirectory+"/source-ca.crt'\nssl_min_protocol_version = 'TLSv1.2'\n")...)
	defer func() {
		if err != nil {
			clear(sourceAuto)
		}
	}()
	sourceReference, err := postgresReplicationAccessReference(
		scope.Attempt,
		bridge,
		"source",
		[][]byte{sourceHBA, sourceAuto},
		proof,
	)
	if err != nil {
		return zero, err
	}
	standbyReference, err := postgresReplicationAccessReference(scope.Attempt, bridge, "standby",
		[][]byte{[]byte(recipe.StandbyPostgresConf), []byte(recipe.StandbyHBA), []byte(recipe.StandbyIdent)}, proof)
	if err != nil {
		return zero, err
	}
	return PostgresReplicationAccessFiles{AttemptID: scope.Attempt.ID, SourceDirectory: sourceDirectory,
		PriorSourceHBASHA256: postgresReplicationFileSHA(
			priorHBA,
		), PriorSourceAutoSHA256: postgresReplicationFileSHA(priorAuto),
		SourceConfig: sourceReference, StandbyConfig: standbyReference, TLS: proof, SourceFiles: []PostgresReplicationAccessFile{
			{Name: "pg_hba.conf", Mode: 0o600, Content: sourceHBA},
			{Name: "postgresql.auto.conf", Mode: 0o600, Content: sourceAuto},
			{Name: "source-ca.crt", Mode: 0o600, Content: bytes.Clone(material.CA)},
			{Name: "server.crt", Mode: 0o600, Content: bytes.Clone(material.SourceCertificate)},
			{Name: "server.key", Mode: 0o600, Content: bytes.Clone(material.SourceKey)},
		}, StandbyFiles: []PostgresReplicationAccessFile{
			{Name: "postgresql.conf", Mode: 0o600, Content: []byte(recipe.StandbyPostgresConf)},
			{Name: "pg_hba.conf", Mode: 0o600, Content: []byte(recipe.StandbyHBA)},
			{Name: "pg_ident.conf", Mode: 0o600, Content: []byte(recipe.StandbyIdent)},
			{Name: "source-ca.crt", Mode: 0o600, Content: bytes.Clone(material.CA)},
			{Name: "client.crt", Mode: 0o600, Content: bytes.Clone(material.StandbyCertificate)},
			{Name: "client.key", Mode: 0o600, Content: bytes.Clone(material.StandbyKey)},
		}}, nil
}

const postgresReplicationSourcePGData = "/var/lib/postgresql/data"

func postgresReplicationSourceDirectory(attemptID string) string {
	return "gp-replication-access-" + strings.ToLower(attemptID)
}

func postgresReplicationAccessReference(
	attempt workexecution.Attempt,
	bridge PostgresReplicationPrivateBridgeObservation,
	side string,
	configs [][]byte,
	tls PostgresReplicationTLSProof,
) (workexecution.Input, error) {
	at, err := ids.Timestamp(ids.KindAttempt, attempt.ID)
	if err != nil {
		return workexecution.Input{}, err
	}
	configDigests := make([]string, len(configs))
	for index, config := range configs {
		configDigests[index] = postgresReplicationFileSHA(config)
	}
	body, err := json.Marshal(struct {
		Attempt, Side, Network, DockerID, Endpoint string
		Plan                                       workexecution.Input
		Source, Standby                            string
		Config                                     []string
		TLS                                        PostgresReplicationTLSProof
	}{attempt.ID, side, bridge.network, bridge.networkID, bridge.sourceEndpointID, attempt.Input,
		bridge.sourceAddress.String(), bridge.standbyAddress.String(), configDigests, tls})
	if err != nil {
		return workexecution.Input{}, invalidReplicationProbe()
	}
	ref := workexecution.Input{ID: ids.DeriveAt(ids.KindPlan, at, attempt.ID, "postgres-replication-access/"+side),
		SHA256: postgresReplicationFileSHA(append([]byte("postgres-replication-access-v1\x00"), body...))}
	return ref, ref.Validate()
}

func postgresReplicationFileSHA(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}
