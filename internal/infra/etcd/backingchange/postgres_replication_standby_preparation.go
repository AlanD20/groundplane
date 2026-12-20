package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedPostgresReplicationStandbyPreparation struct {
	Change         workqueue.Change
	Preparation    change.PostgresReplicationStandbyPreparation
	RecordedAt     time.Time
	ReplayRevision int64
	Seed           change.PostgresReplicationSeedReceipt
	SourceFloor    postgres16protocol.ReplicationIdentity
	Slot           string
	Created        change.PostgresReplicationStandbyCreatedObservation
	Evidence       workexecution.Input
}

// ReadPostgresReplicationStandbyPreparation projects the immutable Create
// receipt into Start authority without accepting another preparation report.
func (repository *Repository) ReadPostgresReplicationStandbyPreparation(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	at time.Time,
) (PreparedPostgresReplicationStandbyPreparation, error) {
	var zero PreparedPostgresReplicationStandbyPreparation
	created, err := repository.PreparePostgresReplicationStandbyCreated(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	return projectPostgresReplicationStandbyPreparation(created)
}

func projectPostgresReplicationStandbyPreparation(
	created PreparedPostgresReplicationStandbyCreated,
) (PreparedPostgresReplicationStandbyPreparation, error) {
	setup, observed := created.create.Basis, created.Observation
	placement := observed.Placement
	preparation := change.PostgresReplicationStandbyPreparation{
		Plan:                setup.Plan,
		Seed:                setup.SeedEvidence,
		SeedReceiptRevision: setup.SeedRevision,
		ProtectedAccess:     placement.StandbyConfig,
		Source:              setup.Source,
		SourceIdentity:      created.create.source.Source,
		ContainerID:         observed.ContainerID,
		ImageReference:      placement.ImageReference,
		ImageID:             placement.ImageID,
		Network:             setup.Bridge.Network,
		NetworkID:           placement.NetworkID,
		SourceEndpointID:    setup.Attached.SourceEndpointID,
		SourceAddress:       setup.Bridge.SourceAddress,
		StandbyAddress:      placement.Address,
		ObservedAt:          observed.ObservedAt,
	}
	if preparation.Validate() != nil {
		return PreparedPostgresReplicationStandbyPreparation{}, invalidPostgresReplicationSlot()
	}
	return PreparedPostgresReplicationStandbyPreparation{
		Change:         created.Change,
		Preparation:    preparation,
		RecordedAt:     created.RecordedAt,
		ReplayRevision: created.ReplayRevision,
		Seed:           setup.Seed,
		SourceFloor:    setup.SlotReceipt.Source,
		Slot:           setup.SlotReceipt.Intent.Slot,
		Created:        observed,
		Evidence:       created.Evidence,
	}, nil
}

func postgresReplicationStandbyGuards(
	prior []keyvalue.Condition,
	key string,
	existing *keyvalue.KeyValue,
) ([]keyvalue.Condition, error) {
	return postgresReplicationStandbyGuardsWithin(keyvalue.MaximumOperations, prior, key, existing)
}

func postgresReplicationStandbyGuardsWithin(
	limit int, prior []keyvalue.Condition, key string, existing *keyvalue.KeyValue,
) ([]keyvalue.Condition, error) {
	row := keyvalue.Condition{Key: key}
	if existing != nil {
		row.ModRevision = existing.ModRevision
	}
	guards, err := keyvalue.MergeExactGuards(prior, []keyvalue.Condition{row})
	if err != nil || len(guards)+1 > limit {
		return nil, invalidPostgresReplicationSlot()
	}
	return guards, nil
}

func freshPostgresReplicationStandbyObservation(observed, earliest, at time.Time) bool {
	return backupruntime.ValidBackupRuntimeInstant(observed) && backupruntime.ValidBackupRuntimeInstant(at) &&
		!observed.Before(earliest) && !observed.After(at) && at.Sub(observed) <= postgresReplicationSlotObservationAge
}
