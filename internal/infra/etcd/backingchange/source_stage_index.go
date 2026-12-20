package backingchange

import (
	"bytes"
	"context"
	"encoding/hex"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const instanceRestoreSourceIndexKind = "backing-instance-restore-source-index"

type instanceRestoreSourceIndex struct {
	Attempt  AttemptRef            `json:"attempt"`
	Plan     workexecution.Input   `json:"plan"`
	Artifact workexecution.Input   `json:"artifact"`
	PointID  string                `json:"point_id"`
	Evidence backupobject.Evidence `json:"evidence"`
}

func instanceRestoreSourceIndexKey(digest []byte) string {
	return "/v1/runtime/backing-restore-source-staging/" + hex.EncodeToString(digest)
}

// PrepareInstanceRestoreSourceIndex must be joined to the original candidate
// grant. Replay checks the already committed index at the exact grant revision;
// it cannot backfill a missing index or switch a stage to another attempt.
func (repository *Repository) PrepareInstanceRestoreSourceIndex(ctx context.Context, ref AttemptRef, revision int64,
	prepared PreparedInstanceGrant,
) (workqueue.Change, error) {
	if prepared.Effect.Step != change.VerifyCandidate || prepared.Effect.Sequence != 1 {
		return workqueue.Change{}, conflict("instance restore source index requires its initial candidate grant")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(loaded.view.Attempt.Attempt,
		loaded.state.Plan, prepared.Effect, prepared.Inputs.Artifact)
	if err != nil {
		return workqueue.Change{}, err
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		artifact.GetPointId(),
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := instanceRestoreSourceIndexKey(digest)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	evidence := artifact.GetExpectedEvidence()
	index := instanceRestoreSourceIndex{
		Attempt:  ref,
		Plan:     prepared.Effect.Plan,
		Artifact: *loaded.state.Plan.RestoreArtifact,
		PointID:  artifact.GetPointId(),
		Evidence: backupobject.Evidence{
			SourceSizeBytes: evidence.GetSourceSizeBytes(), StoredSizeBytes: evidence.GetStoredSizeBytes(),
		},
	}
	copy(index.Evidence.SourceSHA256[:], evidence.GetSourceSha256())
	copy(index.Evidence.StoredSHA256[:], evidence.GetStoredSha256())
	guard := keyvalue.Condition{Key: key}
	grantKey := GrantKey(ref.WorkID, prepared.Effect.Sequence)
	if prepared.ReplayRevision > 0 {
		guard.ModRevision = prepared.ReplayRevision
		if !slices.Contains(
			prepared.Change.Conditions,
			keyvalue.Condition{Key: grantKey, ModRevision: prepared.ReplayRevision},
		) {
			return workqueue.Change{}, conflict("instance restore source replay lacks its exact candidate grant guard")
		}
		retained, err := decodeInstanceRestoreSourceIndex(values[0], key, revision, digest)
		if err != nil || values[0].ModRevision != guard.ModRevision || retained != index {
			return workqueue.Change{}, conflict(
				"instance restore source stage differs from its original candidate grant",
			)
		}
		return workqueue.Change{Conditions: []keyvalue.Condition{guard}}, nil
	}
	if values[0] != nil || !includesInstanceSourceGrant(prepared, ref, grantKey) {
		return workqueue.Change{}, conflict(
			"instance restore source must first be indexed with its new candidate grant",
		)
	}
	encoded, err := encode(instanceRestoreSourceIndexKind, index)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{guard},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: encoded}}}, nil
}

func includesInstanceSourceGrant(prepared PreparedInstanceGrant, ref AttemptRef, grantKey string) bool {
	if !slices.Contains(prepared.Change.Conditions, keyvalue.Condition{Key: grantKey}) {
		return false
	}
	expected, err := encode(grantKind, storedGrant{Attempt: ref, Effect: prepared.Effect})
	if err != nil {
		return false
	}
	defer clear(expected)
	return slices.ContainsFunc(prepared.Change.Mutations, func(mutation keyvalue.Mutation) bool {
		return mutation.Type == keyvalue.MutationPut && mutation.Key == grantKey &&
			bytes.Equal(mutation.Value, expected)
	})
}

func decodeInstanceRestoreSourceIndex(
	value *keyvalue.KeyValue,
	key string,
	revision int64,
	digest []byte,
) (instanceRestoreSourceIndex, error) {
	index, err := decode[instanceRestoreSourceIndex](instanceRestoreSourceIndexKind, value, key, revision)
	if err != nil || value.Version != 1 || index.Attempt.validate() != nil || index.Plan.Validate() != nil ||
		index.Artifact.Validate() != nil {
		return instanceRestoreSourceIndex{}, conflict("instance restore source staging index is unavailable or invalid")
	}
	_, expected, err := executionplan.BackingInstanceRestoreStagingIdentity(
		index.Attempt.TaskID,
		index.Attempt.AttemptID,
		index.PointID,
	)
	if err != nil || !bytes.Equal(expected, digest) {
		return instanceRestoreSourceIndex{}, conflict("instance restore source staging index names another namespace")
	}
	return index, nil
}
