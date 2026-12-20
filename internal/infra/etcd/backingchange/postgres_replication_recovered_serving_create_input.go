package backingchange

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"google.golang.org/protobuf/proto"
)

// InterruptedPostgresReplicationServingCreateInput belongs only to the
// authenticated protected reply. The ordinary delivery exposes references.
type InterruptedPostgresReplicationServingCreateInput struct {
	RuntimeInput    []byte
	CandidateInput  workexecution.Input
	ArtifactID      string
	ManagedEndpoint *change.ManagedEndpointAuthority
	ManagedInput    workexecution.Input
	Conditions      []keyvalue.Condition
	seal            interruptedServingCreateInputSeal
}

type interruptedServingCreateInputSeal struct {
	stage     interruptedPostgresActivationReadStage
	runtime   [sha256.Size]byte
	ref       workexecution.Input
	managed   workexecution.Input
	authority change.ManagedEndpointAuthority
	artifact  string
	guards    []keyvalue.Condition
}

func (input *InterruptedPostgresReplicationServingCreateInput) Clear() {
	clear(input.RuntimeInput)
	*input = InterruptedPostgresReplicationServingCreateInput{}
}

func (repository *Repository) ReadInterruptedPostgresReplicationServingCreateInput(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingCreateInput, error) {
	var zero InterruptedPostgresReplicationServingCreateInput
	scope, err := repository.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.ObservationRevision != 0 {
		return zero, invalidPostgresReplicationServingCreate()
	}
	return repository.readInterruptedPostgresReplicationServingInput(
		ctx,
		ref,
		revision,
		scope,
		scope.deliveryGuards,
		interruptedPostgresThroughServingCreate,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationServingInput(ctx context.Context,
	ref AttemptRef, revision int64, scope InterruptedPostgresReplicationServingCreate, guards []keyvalue.Condition,
	stage interruptedPostgresActivationReadStage,
) (InterruptedPostgresReplicationServingCreateInput, error) {
	var zero InterruptedPostgresReplicationServingCreateInput
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	runtime, runtimeGuards, err := repository.openInterruptedServingCreateRuntime(ctx, ref, loaded, scope.Storage)
	if err != nil {
		return zero, err
	}
	defer clear(runtime.GetCompose().GetCanonicalYaml())
	result := InterruptedPostgresReplicationServingCreateInput{
		CandidateInput: scope.CandidateInput,
		ArtifactID:     scope.ArtifactID,
	}
	for _, guard := range runtimeGuards {
		if !slices.Contains(guards, guard) {
			return zero, invalidPostgresReplicationServingCreate()
		}
	}
	if loaded.state.Plan.Mode == change.Managed {
		authority, approval, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		if approval != scope.ManagedInput || !slices.Contains(runtimeGuards, guard) {
			return zero, invalidPostgresReplicationServingCreate()
		}
		result.ManagedEndpoint, result.ManagedInput, result.seal.authority = &authority, approval, authority
	}
	result.RuntimeInput, err = (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		result.Clear()
		return zero, invalidPostgresReplicationServingCreate()
	}
	result.Conditions = slices.Clone(guards)
	result.seal.guards = slices.Clone(guards)
	result.seal.stage = stage
	result.seal.runtime, result.seal.ref = sha256.Sum256(result.RuntimeInput), result.CandidateInput
	result.seal.managed, result.seal.artifact = result.ManagedInput, result.ArtifactID
	return result, nil
}

// ConfirmInterruptedPostgresReplicationServingCreateInput compares the
// selected input and replacement session before protected delivery.
func (repository *Repository) ConfirmInterruptedPostgresReplicationServingCreateInput(ctx context.Context,
	input InterruptedPostgresReplicationServingCreateInput, session []keyvalue.Condition,
) error {
	return repository.confirmInterruptedPostgresReplicationServingInput(
		ctx,
		input,
		session,
		interruptedPostgresThroughServingCreate,
	)
}

func (repository *Repository) confirmInterruptedPostgresReplicationServingInput(
	ctx context.Context,
	input InterruptedPostgresReplicationServingCreateInput,
	session []keyvalue.Condition,
	stage interruptedPostgresActivationReadStage,
	phase ...[]keyvalue.Condition,
) error {
	seal := input.seal
	if seal.stage != stage || input.CandidateInput.Validate() != nil || len(input.RuntimeInput) == 0 ||
		sha256.Sum256(input.RuntimeInput) != seal.runtime ||
		input.CandidateInput != seal.ref ||
		input.ArtifactID != seal.artifact ||
		input.ManagedInput != seal.managed ||
		(input.ManagedEndpoint == nil) != (input.ManagedInput == (workexecution.Input{})) ||
		input.ManagedEndpoint != nil && *input.ManagedEndpoint != seal.authority ||
		!slices.Equal(input.Conditions, seal.guards) {
		return invalidPostgresReplicationServingCreate()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		append(phase, input.Conditions, session)...,
	)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}
