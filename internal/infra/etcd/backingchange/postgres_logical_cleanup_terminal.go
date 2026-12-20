package backingchange

import (
	"bytes"
	"context"
	"encoding/hex"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) readPostgresLogicalCleanupTerminal(ctx context.Context, view workqueue.View,
	state storedState, stateRevision int64, result storedPostgresInterruptedCleanupResult,
) ([]keyvalue.Condition, error) {
	ref, actor, revision := result.Attempt, result.Replacement, view.ReadRevision
	if result.ShutdownRevision != 0 || result.TransferRevision != 0 || result.RetirementRevision != 0 ||
		result.PlacementRevision != 0 || result.Adopted != nil || result.AdoptionDestinationAbsent ||
		!result.LogicalPayload.Valid() || result.LogicalLaunchRevision <= stateRevision ||
		result.LogicalObservationRevision <= max(result.LogicalLaunchRevision, result.LogicalImportRevision) ||
		result.LogicalImportRevision != 0 && result.LogicalImportRevision <= result.LogicalLaunchRevision ||
		state.Plan.RestoreArtifact == nil {
		return nil, invalidPostgresLogicalInterruption()
	}
	headKey, grantKey := postgresLogicalCleanupHeadKey(ref), postgresLogicalCleanupGrantKey(ref, actor)
	observedKey, launchKey := postgresLogicalInterruptionObservationKey(ref, actor), CandidateLaunchKey(ref.WorkID)
	keys := []string{headKey, grantKey, observedKey, launchKey, GrantKey(ref.WorkID, 1),
		instanceRestoreSourceIndexKey(
			result.Readback.SourceRecoveryKey[:],
		), PostgresServingPublicationKey(ref.WorkID), launchKey + "/postgres-recovery"}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	head, err := decode[storedPostgresLogicalCleanupHead](postgresLogicalCleanupHeadKind, rows[0], headKey, revision)
	if err != nil || head.Actor != actor {
		return nil, invalidPostgresLogicalInterruption()
	}
	grant, err := decode[storedPostgresLogicalCleanupGrant](
		postgresLogicalCleanupGrantKind,
		rows[1],
		grantKey,
		revision,
	)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != rows[0].ModRevision ||
		rows[1].ModRevision <= result.LogicalObservationRevision || rows[1].ModRevision >= view.Item.Revision ||
		grant.Binding.Attempt != ref || grant.Binding.Replacement != actor || grant.Binding.ReplacementProcess == [16]byte{} ||
		grant.Binding.Plan != result.Plan || grant.Binding.CandidateGrantRevision != stateRevision ||
		grant.Binding.LaunchRevision != result.LogicalLaunchRevision || grant.Binding.ImportRevision != result.LogicalImportRevision ||
		grant.ObservationRevision != result.LogicalObservationRevision ||
		!recordcodec.IsCanonicalUTC(grant.AdmittedAt) || result.Readback.ObservedAt.Before(grant.AdmittedAt) ||
		rows[5] != nil || rows[6] != nil {
		return nil, invalidPostgresLogicalInterruption()
	}
	observed, err := decode[storedPostgresLogicalInterruptionObservation](
		postgresLogicalInterruptionObservationKind, rows[2], observedKey, revision)
	binding := grant.Binding
	binding.ExecutorRevision = observed.Binding.ExecutorRevision
	if err != nil || rows[2].Version != 1 || rows[2].ModRevision != grant.ObservationRevision ||
		observed.Binding != binding || observed.Observation.Actor != actor || observed.Observation.Payload != result.LogicalPayload ||
		observed.Observation.LaunchRevision != result.LogicalLaunchRevision ||
		evidence(rows[2].Value, result.Plan) != grant.ObservationEvidence ||
		logicalCleanupGrant(observed.Observation, grant, rows[1].ModRevision, true).Validate() != nil {
		return nil, invalidPostgresLogicalInterruption()
	}
	var launch agentpb.BackingChangeCandidateLaunch
	if rows[3] == nil || rows[3].Version != 1 || rows[3].ModRevision != result.LogicalLaunchRevision ||
		len(rows[3].Value) > maximumCandidateLaunchBytes || proto.Unmarshal(rows[3].Value, &launch) != nil {
		return nil, invalidPostgresLogicalInterruption()
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&launch)
	logical := launch.GetPostgresLogical()
	reference := workexecution.Input{
		ID:     logical.GetArtifact().GetInputId(),
		SHA256: hex.EncodeToString(logical.GetArtifact().GetSha256()),
	}
	if err != nil || !bytes.Equal(canonical, rows[3].Value) || logical == nil ||
		reference != *state.Plan.RestoreArtifact ||
		logical.GetStageVolumeName() != result.Readback.CandidateStageVolume ||
		logical.GetCandidateVolumeId() != state.Plan.CandidateVolume ||
		result.LogicalPayload != (change.PostgresStorageIdentity{Device: logical.GetPayloadDevice(), Inode: logical.GetPayloadInode()}) ||
		observed.Observation.ContainerID != launch.GetContainerId() ||
		!matchesPostgresCandidateCleanupReadback(
			result.Readback,
			ref,
			state.Plan,
			stateRevision,
			rows[1].ModRevision,
			launch.GetContainerId(),
		) {
		return nil, invalidPostgresLogicalInterruption()
	}
	candidate, err := decode[storedGrant](grantKind, rows[4], keys[4], revision)
	if err != nil || rows[4].Version != 1 || rows[4].ModRevision != stateRevision ||
		candidate != (storedGrant{Attempt: ref, Effect: *state.Cutover.Pending}) {
		return nil, invalidPostgresLogicalInterruption()
	}
	switch {
	case result.LogicalImportRevision == 0:
		if rows[7] != nil {
			return nil, invalidPostgresLogicalInterruption()
		}
	default:
		imported, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
			rows[7],
			keys[7],
			result.LogicalLaunchRevision,
			revision,
		)
		if err != nil || rows[7].ModRevision != result.LogicalImportRevision ||
			imported.ContainerID != launch.GetContainerId() ||
			imported.PayloadDevice != result.LogicalPayload.Device ||
			imported.PayloadInode != result.LogicalPayload.Inode ||
			imported.LogicalRestoreToolVersion == "" {
			return nil, invalidPostgresLogicalInterruption()
		}
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index].Key = key
		if rows[index] != nil {
			guards[index].ModRevision = rows[index].ModRevision
		}
	}
	return guards, nil
}
