package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (repository *Repository) readMissingPrimaryStoppedDormant(ctx context.Context, ref AttemptRef, revision int64,
	plan change.Plan, runtime *agentpb.BackingInstanceRuntime, prior change.ManagedPostgresTopology,
	recovered executionplan.PostgresRecoveryObservation, placementRevision int64,
) (*executionplan.DormantBackingCandidate, keyvalue.Condition, error) {
	key := postgresDormantKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key}
	if rows[0] == nil {
		return nil, guard, nil
	}
	dormant, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](
		rows[0],
		key,
		placementRevision,
		revision,
	)
	if err != nil || placementRevision <= 0 || dormant.ContainerID == prior.Primary.ContainerID ||
		dormant.ContainerID == prior.Proxy.ContainerID ||
		(change.PostgresStorageIdentity{Device: dormant.DataDevice, Inode: dormant.DataInode}) == prior.PrimaryStorage {
		return nil, keyvalue.Condition{}, invalidManagedStoppedStorageRetirement()
	}
	if _, err := executionplan.ValidateDormantPostgresCandidate(dormant, plan, runtime, recovered); err != nil {
		return nil, keyvalue.Condition{}, err
	}
	guard.ModRevision = rows[0].ModRevision
	return &dormant, guard, nil
}
