package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresOriginalRestartDelivery struct {
	InterruptedPostgresOriginalRecoveryScope
	OriginalArtifact []byte
	Retired          InterruptedPostgresOriginalCandidateRetired
	RetiredRevision  int64
	Issued           *InterruptedPostgresOriginalIssuedRestart
}

type InterruptedPostgresOriginalIssuedRestart struct {
	Request    PostgresOriginalRestartRequest
	GrantedTo  workexecution.Identity
	Revision   int64
	RecordedAt time.Time
	ExpiresAt  time.Time
}

// ReadInterruptedPostgresOriginalRestart binds the exact acknowledged applied
// artifact, durable candidate absence and optional issued Start. An existing
// grant is for inspection on reconnect and never permits another Docker Start.
func (repository *Repository) ReadInterruptedPostgresOriginalRestart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
) (InterruptedPostgresOriginalRestartDelivery, error) {
	var zero InterruptedPostgresOriginalRestartDelivery
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	owned := false
	defer func() {
		if !owned {
			clearInterruptedPostgresServingInputs(scope.Inputs)
		}
	}()
	retired, retiredRevision, proof, guards, err := repository.readOriginalRecoveryRetired(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	artifactKey := backingpostgresruntime.Key(scope.Plan.Environment, scope.Plan.Service)
	startKey := postgresOriginalRecoveryRestartKey(ref)
	rows, err := repository.readExact(ctx, revision, artifactKey, startKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Key != artifactKey || row.ModRevision != scope.Original.ServingRevision {
		return zero, conflict("PostgreSQL original restart applied runtime changed since review")
	}
	record, err := backingpostgresruntime.Decode(row.Value)
	if err != nil {
		return zero, err
	}
	defer clear(record.Artifact)
	hash := sha256.Sum256(record.Artifact)
	if record.EnvironmentID != scope.Plan.Environment || record.ServiceID != scope.Plan.Service ||
		record.LocalImageID != scope.Original.Target.ImageID || hex.EncodeToString(hash[:]) != scope.Original.AppliedArtifactSHA256 {
		return zero, conflict("PostgreSQL original restart applied artifact differs from its reviewed predecessor")
	}
	artifact, service, err := backingpostgresruntime.Select(record)
	if err != nil || artifact.GetArtifactId() != scope.Original.AppliedArtifactID ||
		artifact.GetAuthorizedVolumeDir() != scope.Original.AuthorizedVolumeDirectory || service.GetComposeName() != scope.Original.Target.ComposeName {
		return zero, conflict("PostgreSQL original restart applied artifact lost its exact original scope")
	}
	startGuard := keyvalue.Condition{Key: startKey}
	var issued *InterruptedPostgresOriginalIssuedRestart
	if row := rows[1]; row != nil {
		grant, err := openOriginalRecoveryRestart(row, startKey, revision, scope, retired, retiredRevision, proof)
		if err != nil {
			return zero, err
		}
		startGuard.ModRevision = row.ModRevision
		issued = &InterruptedPostgresOriginalIssuedRestart{
			Request:    grant.Request,
			GrantedTo:  grant.Replacement,
			Revision:   row.ModRevision,
			RecordedAt: grant.RecordedAt,
			ExpiresAt:  grant.ExpiresAt,
		}
	}
	scope.Conditions, err = JoinPostgresCredentialReadConditions(guards,
		[]keyvalue.Condition{{Key: artifactKey, ModRevision: row.ModRevision}, startGuard})
	if err != nil {
		return zero, err
	}
	owned = true
	return InterruptedPostgresOriginalRestartDelivery{InterruptedPostgresOriginalRecoveryScope: scope,
		OriginalArtifact: bytes.Clone(
			record.Artifact,
		), Retired: retired.Readback, RetiredRevision: retiredRevision, Issued: issued}, nil
}
