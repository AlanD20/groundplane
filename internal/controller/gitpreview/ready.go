package gitpreview

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const readyKind = "git-preview-ready"

// ReadyProof records the latest head whose Release and public hostname were
// both verified under the same generation and policy conditions.
type ReadyProof struct {
	Generation           uint64 `json:"generation"`
	HeadRevision         uint64 `json:"head_revision"`
	HeadSHA              string `json:"head_sha"`
	ConnectionGeneration uint64 `json:"connection_generation"`
	EnvironmentID        string `json:"environment_id"`
	ServiceID            string `json:"service_id"`
	RouteID              string `json:"route_id"`
	ReleaseID            string `json:"release_id"`
	ImageDigest          string `json:"image_digest"`
}

func readyKey(state State) string { return root + "ready/" + generationKey(state, "owner", 0) }

func (proof ReadyProof) validFor(state State) bool {
	return proof.Generation == state.Generation && proof.HeadRevision > 0 &&
		proof.ConnectionGeneration == state.ConnectionGeneration && validSHA(proof.HeadSHA) &&
		proof.EnvironmentID == state.EnvironmentID && proof.ServiceID == state.ServiceID && proof.RouteID == state.RouteID &&
		ids.Validate(
			ids.KindEnvironment,
			proof.EnvironmentID,
		) == nil && ids.Validate(ids.KindService, proof.ServiceID) == nil &&
		ids.Validate(ids.KindRoute, proof.RouteID) == nil && ids.Validate(ids.KindDeployment, proof.ReleaseID) == nil &&
		digestPattern.MatchString(proof.ImageDigest)
}

// ReadReady returns the independently fenced readiness proof for the selected
// head. A retained proof for an earlier head cannot authorize a newer URL.
func (repository *Repository) ReadReady(ctx context.Context, state State, revision int64) (ReadyProof, error) {
	if !state.valid() || revision <= 0 {
		return ReadyProof{}, nativeMismatch()
	}
	proof, _, err := repository.readReady(ctx, state, revision)
	if err != nil || proof.HeadRevision != state.HeadRevision {
		return ReadyProof{}, err
	}
	return proof, nil
}

func (repository *Repository) readReady(
	ctx context.Context, state State, revision int64,
) (ReadyProof, keyvalue.Condition, error) {
	key := readyKey(state)
	guard := keyvalue.Condition{Key: key}
	rows, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return ReadyProof{}, guard, err
	}
	if rows == nil || len(rows.Values) != 1 || rows.ReadRevision <= 0 ||
		revision > 0 && revision != rows.ReadRevision {
		return ReadyProof{}, guard, corruptPreview()
	}
	defer keyvalue.ClearValues(rows.Values)
	entry := rows.Values[0]
	if entry == nil {
		return ReadyProof{}, guard, nil
	}
	proof, err := recordcodec.Decode[ReadyProof](entry.Value, readyKind)
	if err != nil || entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > rows.ReadRevision ||
		!proof.validFor(state) ||
		proof.HeadRevision == state.HeadRevision && proof.HeadSHA != state.HeadSHA {
		return ReadyProof{}, guard, corruptPreview()
	}
	if proof.HeadRevision > state.HeadRevision {
		return ReadyProof{}, guard, stateConflict()
	}
	guard.ModRevision = entry.ModRevision
	return proof, guard, nil
}

func (repository *Repository) recordReady(
	ctx context.Context, state State, release ReleaseReceipt, conditions []keyvalue.Condition,
) error {
	proof := ReadyProof{Generation: state.Generation, HeadRevision: state.HeadRevision, HeadSHA: state.HeadSHA,
		ConnectionGeneration: state.ConnectionGeneration, EnvironmentID: state.EnvironmentID, ServiceID: state.ServiceID,
		RouteID: state.RouteID, ReleaseID: release.DeploymentID, ImageDigest: release.ImageDigest}
	if state.Phase != PhaseOpen || !proof.validFor(state) || len(conditions) == 0 {
		return nativeMismatch()
	}
	prior, guard, err := repository.readReady(ctx, state, 0)
	if err != nil {
		return err
	}
	if prior.HeadRevision == proof.HeadRevision && prior != proof {
		return stateConflict()
	}
	var writes []keyvalue.Mutation
	if prior != proof {
		value, err := recordcodec.Encode(readyKind, proof)
		if err != nil {
			return err
		}
		writes = append(writes, put(guard.Key, value))
	}
	result, err := repository.store.Transact(ctx, append(slices.Clone(conditions), guard), writes)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return stateConflict()
	}
	return nil
}
