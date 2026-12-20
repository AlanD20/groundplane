package backingpostgresruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Restoral renews the observed process generation while retaining the
// acknowledged artifact, original owner and authored configuration authority.
type Restoral struct {
	Attempt             workexecution.Attempt                        `json:"attempt"`
	RecoveryAttempt     *workexecution.Attempt                       `json:"recovery_attempt,omitempty"`
	Predecessor         change.DirectPredecessor                     `json:"predecessor"`
	Original            executionplan.PostgresRollbackStartedRuntime `json:"original"`
	StableAlias         string                                       `json:"stable_alias"`
	NetworkName         string                                       `json:"network_name"`
	ServerVersion       string                                       `json:"server_version"`
	PostmasterStartedAt time.Time                                    `json:"postmaster_started_at"`
	ObservedAt          time.Time                                    `json:"observed_at"`
	RunningRevision     int64                                        `json:"running_revision"`
	PolicyRevision      int64                                        `json:"policy_revision,omitempty"`
}

func validateRestoral(record Record, artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService) error {
	saved := record.Restoral
	previous, running, attempt := saved.Predecessor, saved.Original, saved.Attempt
	digest := sha256.Sum256(record.Artifact)
	network, networkErr := networkname.New(previous.ConsumerNetworkID)
	version, versionErr := postgres16protocol.ParseServerVersion(saved.ServerVersion)
	address, addressErr := netip.ParseAddr(running.Address)
	requiresPolicy := previous.Target.RestartPolicy.Name != "" && previous.Target.RestartPolicy.Name != "no"
	if attempt.Validate() != nil || attempt.FinishedAt == nil || attempt.Result == nil ||
		attempt.Outcome != workexecution.Failed && attempt.Outcome != workexecution.Cancelled &&
			attempt.Outcome != workexecution.Superseded ||
		attempt.Executor.HostID != previous.HostID || previous.Target.Validate() != nil || previous.Target.Engine != change.Postgres ||
		previous.AppliedArtifactSHA256 != hex.EncodeToString(
			digest[:],
		) || previous.Target.ImageID != record.LocalImageID ||
		previous.Target.EnvironmentID != record.EnvironmentID || previous.Target.ServiceID != record.ServiceID ||
		previous.Target.ComposeName != service.GetComposeName() || previous.AppliedArtifactID != artifact.GetArtifactId() ||
		previous.AuthorizedVolumeDirectory != artifact.GetAuthorizedVolumeDir() ||
		!restoralSourceMatches(
			record,
			previous,
		) || !slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
		return volume.GetVolumeId() == previous.Target.DataVolumeID &&
			volume.GetComposeName() == previous.Target.DataVolumeKey
	}) ||
		!recordcodec.ValidSHA256(running.NetworkID) || strings.TrimLeft(running.NetworkID, "0") == "" ||
		!recordcodec.ValidSHA256(running.EndpointID) || strings.TrimLeft(running.EndpointID, "0") == "" ||
		addressErr != nil || !address.IsGlobalUnicast() || address.Is4In6() || address.Zone() != "" || address.String() != running.Address ||
		running.ContainerID != previous.Target.ContainerID || running.LocalImageID != previous.Target.ImageID ||
		running.ArtifactSHA256 != previous.AppliedArtifactSHA256 || !running.Storage.Valid() ||
		!recordcodec.IsCanonicalUTC(running.StartedAt) || !running.StartedAt.After(previous.Target.StartedAt) ||
		networkErr != nil || network != saved.NetworkName || saved.StableAlias != backingendpoint.New(record.ServiceID) ||
		versionErr != nil || version != saved.ServerVersion || !recordcodec.IsCanonicalUTC(saved.PostmasterStartedAt) ||
		saved.PostmasterStartedAt.Before(running.StartedAt.Truncate(time.Microsecond)) ||
		!recordcodec.IsCanonicalUTC(saved.ObservedAt) || saved.ObservedAt.Before(saved.PostmasterStartedAt) ||
		!validRestoralObservationAttempt(saved) || saved.RunningRevision <= previous.ServingRevision ||
		requiresPolicy &&
			saved.PolicyRevision <= saved.RunningRevision || !requiresPolicy && saved.PolicyRevision != 0 {
		return invalid()
	}
	return nil
}

func validRestoralObservationAttempt(saved *Restoral) bool {
	if saved.RecoveryAttempt == nil {
		return !saved.ObservedAt.After(*saved.Attempt.FinishedAt)
	}
	forward, recovery := saved.Attempt, *saved.RecoveryAttempt
	return forward.Direction == workexecution.Forward && recovery.Validate() == nil &&
		recovery.Direction == workexecution.Recovery &&
		recovery.Outcome == workexecution.Succeeded &&
		recovery.Executor.Executor == workexecution.Agent &&
		recovery.StartedAt != nil &&
		recovery.FinishedAt != nil &&
		recovery.Result != nil &&
		recovery.Number > forward.Number &&
		recovery.Executor.HostID == forward.Executor.HostID &&
		recovery.TaskID == forward.TaskID &&
		recovery.WorkItemID == forward.WorkItemID &&
		recovery.Input == forward.Input &&
		!recovery.StartedAt.Before(*forward.FinishedAt) &&
		!saved.Original.StartedAt.Before(*forward.FinishedAt) &&
		!saved.ObservedAt.After(*recovery.FinishedAt)
}

func restoralSourceMatches(record Record, prior change.DirectPredecessor) bool {
	target := prior.Target
	switch {
	case record.Provisioning != nil:
		source := record.Provisioning
		return source.Attempt.Executor.HostID == prior.HostID && source.Observation.ContainerID == target.ContainerID &&
			source.Attempt.Input.ID == target.AppliedPlanID && source.RenderGeneration == target.RenderGeneration
	case record.Restore != nil:
		source := record.Restore
		return source.Attempt.Executor.HostID == prior.HostID && source.Observation.ContainerID == target.ContainerID &&
			source.Restore.Plan.ID == target.AppliedPlanID && source.RenderGeneration == target.RenderGeneration
	case record.RuntimeChange != nil:
		source := record.RuntimeChange
		return source.Attempt.Executor.HostID == prior.HostID &&
			source.RuntimeChange.Restarted.Serving.Candidate.Prepared.ContainerID == target.ContainerID &&
			source.RuntimeChange.Plan.ID == target.AppliedPlanID && source.RenderGeneration == target.RenderGeneration
	case record.Rollback != nil:
		source := record.Rollback
		original := source.Rollback.Original.Target
		return source.Attempt.Executor.HostID == prior.HostID &&
			source.Rollback.Witness.Request.Original.ContainerID == target.ContainerID &&
			original.AppliedPlanID == target.AppliedPlanID &&
			original.RenderGeneration == target.RenderGeneration
	case record.Deployment != nil:
		return record.Deployment.Executor.HostID == prior.HostID &&
			record.Deployment.RenderGeneration == target.RenderGeneration
	default:
		return false
	}
}
