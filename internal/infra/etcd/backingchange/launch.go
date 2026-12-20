package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumCandidateLaunchBytes = 512

type PreparedCandidateLaunch struct {
	Change         workqueue.Change
	Launch         *agentpb.BackingChangeCandidateLaunch
	LaunchRevision int64
}

func CandidateLaunchKey(workID string) string {
	return "/v1/runtime/backing-change/" + workID + "/candidate-launch"
}

// PrepareCandidateLaunch writes exactly one pre-start identity under the
// committed VerifyCandidate grant. The controller joins session authority
// and commits before returning an acknowledgement to the Agent.
func (repository *Repository) PrepareCandidateLaunch(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, at time.Time,
) (PreparedCandidateLaunch, error) {
	var zero PreparedCandidateLaunch
	grant, validate, err := repository.requireCandidateLaunchGrant(ctx, ref, revision, request, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	key := CandidateLaunchKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	prepared := PreparedCandidateLaunch{Change: grant.Change}
	if value := values[0]; value != nil {
		if value.Key != key || value.Version != 1 || value.ModRevision <= grant.ReplayRevision ||
			value.ModRevision > revision ||
			len(value.Value) == 0 ||
			len(value.Value) > maximumCandidateLaunchBytes {
			return zero, conflict("durable candidate launch is invalid")
		}
		retained := &agentpb.BackingChangeCandidateLaunch{}
		if err := proto.Unmarshal(value.Value, retained); err != nil {
			return zero, conflict("durable candidate launch cannot be decoded")
		}
		check := proto.CloneOf(request)
		check.Action = &agentpb.BackingChangeLaunchRequest_Record{Record: retained}
		if err := validate(check); err != nil {
			return zero, err
		}
		if !request.GetLookup() && !proto.Equal(request.GetRecord(), retained) {
			return zero, conflict("candidate launch differs from its first acknowledged runtime")
		}
		prepared.Change.Conditions = append(
			prepared.Change.Conditions,
			keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
		)
		prepared.Launch, prepared.LaunchRevision = retained, value.ModRevision
		return prepared, nil
	}
	prepared.Change.Conditions = append(prepared.Change.Conditions, keyvalue.Condition{Key: key})
	if request.GetLookup() {
		return prepared, nil
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request.GetRecord())
	if err != nil || len(raw) > maximumCandidateLaunchBytes {
		return zero, conflict("candidate launch exceeds its durable receipt bounds")
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Launch = proto.CloneOf(request.GetRecord())
	return prepared, nil
}

func (repository *Repository) requireCandidateLaunchGrant(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, at time.Time,
) (_ PreparedInstanceGrant, _ func(*agentpb.BackingChangeLaunchRequest) error, resultErr error) {
	var noGrant PreparedInstanceGrant
	if request.GetEffectSequence() != 1 || request.GetGrantRevision() <= 0 {
		return noGrant, nil, conflict("candidate launch requires its committed verification grant")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return noGrant, nil, err
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, request.GetEffectSequence(), at)
	if err != nil {
		return noGrant, nil, err
	}
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(grant.Inputs)
		}
	}()
	if grant.ReplayRevision != request.GetGrantRevision() || grant.Effect.Step != change.VerifyCandidate {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return noGrant, nil, conflict("candidate launch grant was superseded or never committed")
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(
		grant.Inputs.Artifact,
		*loaded.state.Plan.RestoreArtifact,
	)
	if err != nil {
		return noGrant, nil, err
	}
	validate := func(record *agentpb.BackingChangeLaunchRequest) error {
		attempt := loaded.view.Attempt.Attempt
		if loaded.state.Plan.Operation == change.ReplaceWithDatabase {
			return executionplan.ValidateBackingChangeLogicalLaunch(record, attempt, loaded.state.Plan, artifact)
		}
		return executionplan.ValidateBackingChangeLaunch(record, attempt, artifact.GetArchive().GetFormat())
	}
	if err := validate(request); err != nil {
		return noGrant, nil, err
	}
	return grant, validate, nil
}
