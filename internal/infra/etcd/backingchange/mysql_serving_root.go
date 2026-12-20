package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type MySQLServingRootEvidence struct {
	Pin        *agentpb.BackingInstanceMySQLServingRoot
	Encrypted  entryvalues.SecretGeneration
	Conditions []keyvalue.Condition
}

func (evidence *MySQLServingRootEvidence) Clear() {
	clear(evidence.Encrypted.Ciphertext)
	evidence.Encrypted.Ciphertext = nil
}

// ReviewMySQLServingRoot seals the entry generation selected by the exact
// generated environment file in the reviewed serving Compose artifact.
func (repository *Repository) ReviewMySQLServingRoot(ctx context.Context, runtime *agentpb.BackingInstanceRuntime,
	revision int64,
) (*agentpb.BackingInstanceMySQLServingRoot, []keyvalue.Condition, error) {
	evidence, err := repository.readMySQLServingRoot(ctx, runtime, revision)
	defer evidence.Clear()
	if err != nil {
		return nil, nil, err
	}
	return evidence.Pin, evidence.Conditions, nil
}

// PrepareMySQLServingRoot permits lending the reviewed root while the saved
// shutdown intent is active and before its clean-stop proof has been recorded.
// The Controller must confirm these compares joined with the live Agent session
// before opening the protected generation.
func (repository *Repository) PrepareMySQLServingRoot(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeMySQLServingRootRequest, at time.Time,
) (MySQLServingRootEvidence, error) {
	var zero MySQLServingRootEvidence
	reviewedRuntime, _, err := executionplan.MySQLServingRootRoute(request)
	if err != nil {
		return zero, err
	}
	scope := request.GetScope().GetScope()
	stopped, err := repository.PrepareMySQLHandoff(ctx, ref, revision, scope, executionplan.MySQLCleanStop, nil, at)
	if err != nil || stopped.Observation != nil {
		if err != nil {
			return zero, err
		}
		return zero, conflict("MySQL serving root cannot be delivered after candidate shutdown")
	}
	key := mysqlHandoffKey(ref.WorkID, executionplan.MySQLShutdownIntent)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil {
		return zero, conflict("MySQL serving root requires a durable shutdown intent")
	}
	intent, err := readCandidateCheckpoint[string](values[0], key, scope.GetGrantRevision(), revision)
	if err != nil {
		return zero, err
	}
	digest := sha256.Sum256([]byte(intent))
	if !bytes.Equal(digest[:], request.GetShutdownIntentSha256()) {
		return zero, conflict("MySQL serving root belongs to a different candidate shutdown intent")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.CandidateInput != reviewedRuntime {
		return zero, conflict("MySQL serving root belongs to a different candidate runtime")
	}
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
	if err != nil {
		return zero, err
	}
	if !proto.Equal(runtime.GetMysqlServingRoot(), request.GetRoot()) {
		return zero, conflict("MySQL serving root differs from its reviewed generation")
	}
	evidence, err := repository.readMySQLServingRoot(ctx, runtime, revision)
	if err != nil {
		return zero, err
	}
	if !proto.Equal(evidence.Pin, request.GetRoot()) {
		evidence.Clear()
		return zero, conflict("MySQL serving root generation changed after review")
	}
	evidence.Conditions, err = keyvalue.MergeExactGuards(stopped.Change.Conditions, evidence.Conditions)
	if err != nil {
		evidence.Clear()
		return zero, err
	}
	return evidence, nil
}

func (repository *Repository) readMySQLServingRoot(ctx context.Context, runtime *agentpb.BackingInstanceRuntime,
	revision int64,
) (MySQLServingRootEvidence, error) {
	var zero MySQLServingRootEvidence
	compose := runtime.GetCompose()
	environment := compose.GetOwnerId()
	if !backingcatalog.ValidImage("mysql", "8.4", runtime.GetImageReference()) ||
		ids.Validate(ids.KindEnvironment, environment) != nil || len(runtime.GetFiles()) != 1 || revision <= 0 {
		return zero, conflict("MySQL serving root requires its reviewed generated environment file")
	}
	configurations, err := runtimeconfiguration.New(repository.store)
	if err != nil {
		return zero, err
	}
	snapshot, head, err := configurations.ReadAcknowledged(ctx, environment, revision)
	if err != nil {
		return zero, err
	}
	ref, err := mySQLRootFileReference(runtime.GetFiles()[0], compose.GetArtifactId(), snapshot, head)
	if err != nil {
		return zero, err
	}
	key := entryvalues.SecretKey(ref.EntryID, ref.ValueGenerationID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	value := values[0]
	if value == nil || value.Key != key || value.Version != 1 || value.ModRevision <= 0 || value.ModRevision > head {
		return zero, conflict("MySQL serving root generation is absent or unauthenticated")
	}
	encrypted, err := entryvalues.DecodeSecret(value.Value)
	if err != nil || encrypted.EnvironmentID != environment || encrypted.EntryID != ref.EntryID ||
		encrypted.GenerationID != ref.ValueGenerationID {
		clear(encrypted.Ciphertext)
		return zero, conflict("MySQL serving root is owned by a different environment or generation")
	}
	digest := sha256.Sum256(value.Value)
	pin := &agentpb.BackingInstanceMySQLServingRoot{EntryId: ref.EntryID, GenerationId: ref.ValueGenerationID,
		EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: value.ModRevision, Sha256: digest[:]}}
	return MySQLServingRootEvidence{Pin: pin, Encrypted: encrypted, Conditions: []keyvalue.Condition{
		{Key: runtimeconfiguration.HeadKey(environment), ModRevision: head}, {Key: key, ModRevision: value.ModRevision},
	}}, nil
}

func mySQLRootFileReference(reviewed *agentpb.MaterializeFile, artifact string, snapshot runtimeconfiguration.Snapshot,
	head int64,
) (taskmaterialization.EntryValueReference, error) {
	var zero taskmaterialization.EntryValueReference
	if head <= 0 || len(snapshot.Files) != 1 {
		return zero, conflict("MySQL serving environment configuration has not been acknowledged")
	}
	file := snapshot.Files[0]
	source := file.Source.GeneratedEnvironment
	if taskmaterialization.ValidateRecord(file, snapshot.Generation) != nil || source == nil ||
		file.ServiceID != "" || file.ServiceName != "" ||
		file.OutputKind != taskmaterialization.OutputGeneratedEnvironment ||
		reviewed.GetArtifactId() != artifact || reviewed.GetMaterializationId() != file.MaterializationID ||
		reviewed.GetEnvironmentId() != file.EnvironmentID || reviewed.GetDestination() != file.Destination ||
		reviewed.GetServiceId() != file.ServiceID || reviewed.GetServiceName() != file.ServiceName ||
		reviewed.GetOutputKind() != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV ||
		reviewed.GetUid() != file.UID || reviewed.GetGid() != file.GID || reviewed.GetMode() != file.Mode ||
		reviewed.GetLength() != file.Length || hex.EncodeToString(reviewed.GetSha256()) != file.SHA256 {
		return zero, conflict("MySQL serving environment file differs from its reviewed materialization")
	}
	for _, entry := range source.Values {
		if entry.Name == executionplan.MySQLServingRootEntryName && entry.Secret == nil &&
			entry.Value.Storage == taskmaterialization.EntryValueStorageSecret {
			return entry.Value, nil
		}
	}
	return zero, conflict("reviewed MySQL serving environment file has no protected root generation")
}
