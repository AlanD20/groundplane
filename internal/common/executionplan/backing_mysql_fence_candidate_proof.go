package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func validateMySQLFenceProgress(bound BoundBackingChange, attempt workexecution.Attempt, fence backingchange.Effect,
	revision int64, verified backingchange.Receipt,
) error {
	if bound.Plan.Mode != backingchange.Direct || bound.Plan.Operation != backingchange.RestoreInstance ||
		(bound.Prior == nil) == (bound.PriorAbsence == nil) || len(bound.Cutover.Receipts) > 1 {
		return invalidBackingChangeDelivery()
	}
	if len(bound.Cutover.Receipts) == 1 && (bound.Cutover.Receipts[0] != verified ||
		bound.Cutover.Pending != nil && (*bound.Cutover.Pending != fence || bound.PendingGrantRevision != revision)) {
		return invalidBackingChangeDelivery()
	}
	progress, err := bound.Plan.NewCutover(attempt.Input)
	if err != nil {
		return err
	}
	progress, err = progress.Begin(bound.Plan)
	if err != nil {
		return err
	}
	progress, err = progress.Acknowledge(bound.Plan, verified)
	if err != nil {
		return err
	}
	progress, err = progress.Begin(bound.Plan)
	if err != nil || progress.Pending == nil || *progress.Pending != fence {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validateMySQLFenceCandidateProof(
	bound BoundBackingChange,
	attempt workexecution.Attempt,
	proof MySQLFenceCandidateEvidence,
) error {
	if err := ValidateVerifiedMySQLCandidate(proof.Dormant, bound.Plan, bound.Runtime, proof.Verified); err != nil {
		return err
	}
	if err := ValidateMySQLLoaderObservation(proof.Loader, proof.Launch, attempt, bound.Plan, bound.Artifact,
		bound.Runtime, proof.GrantedAt); err != nil {
		return err
	}
	handoff := [4]*agentpb.BackingChangeMySQLHandoffObservation{
		{Evidence: &agentpb.BackingChangeMySQLHandoffObservation_ShutdownIntent{ShutdownIntent: proof.Shutdown}},
		{Evidence: &agentpb.BackingChangeMySQLHandoffObservation_CleanStop{CleanStop: proof.Stopped}},
		{Evidence: &agentpb.BackingChangeMySQLHandoffObservation_TransferIntent{TransferIntent: proof.Transfer}},
		{Evidence: &agentpb.BackingChangeMySQLHandoffObservation_Transferred{Transferred: proof.Adopted}},
	}
	for index, observed := range handoff {
		if _, err := MySQLHandoffEvidence(MySQLShutdownIntent+agentpb.BackingChangeMySQLHandoffStage(index), observed); err != nil {
			return err
		}
	}
	if err := validateMySQLFenceHandoffOwner(bound, proof); err != nil {
		return err
	}
	_, err := ValidateDormantMySQLCandidate(proof.Dormant, bound.Plan, bound.Runtime, proof.Shutdown, proof.Adopted)
	return err
}

func validateMySQLFenceHandoffOwner(bound BoundBackingChange, proof MySQLFenceCandidateEvidence) error {
	stopped := time.Unix(0, proof.Stopped.GetFinishedAtUnixNano())
	if proof.Shutdown.GetCandidateId() != proof.Launch.GetContainerId() ||
		proof.Shutdown.GetLoaderId() != proof.Loader.HelperID ||
		proof.Shutdown.GetSourceVolume() != proof.Launch.GetMysql().GetDataVolume() ||
		!bytes.Equal(proof.Shutdown.GetCatalogSha256(), bound.Artifact.GetArchive().GetCatalogInventorySha256()) ||
		!stopped.After(time.Unix(0, proof.Loader.StartedAtUnixNano)) ||
		stopped.After(proof.GrantedAt) ||
		proof.Transfer.GetDevice() != proof.Adopted.GetTargetDevice() ||
		proof.Transfer.GetInode() != proof.Adopted.GetTargetInode() ||
		proof.Adopted.GetServerUuid() != proof.Loader.ServerUUID ||
		proof.Adopted.GetDockerVolume() != MySQLCandidateManagedVolume(bound.Plan) {
		return invalidBackingChangeDelivery()
	}
	if original := bound.Prior; original != nil && (original.Target.Engine != backingchange.MySQL ||
		original.Target.ContainerID == proof.Dormant.ContainerID || original.Target.ContainerID == proof.Launch.GetContainerId() ||
		original.Target.DataVolumeID == proof.Dormant.DataVolumeID) {
		return invalidBackingChangeDelivery()
	}
	if absence := bound.PriorAbsence; absence != nil && (absence.PriorRuntime != nil &&
		(absence.PriorRuntime.ContainerID == proof.Dormant.ContainerID || absence.PriorRuntime.ContainerID == proof.Launch.GetContainerId()) ||
		absence.RetainedVolume != nil && absence.RetainedVolume.ID == proof.Dormant.DataVolumeID) {
		return invalidBackingChangeDelivery()
	}
	return nil
}
