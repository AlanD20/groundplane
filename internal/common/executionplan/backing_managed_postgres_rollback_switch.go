package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// OpenManagedPostgresRollbackSwitch opens the reverse route only against an
// issued SwitchToOriginal effect and its acknowledged original start. Its
// caller authenticates the start receipt and owns the one-use dispatch CAS.
func OpenManagedPostgresRollbackSwitch(plan backingchange.RollbackPlan, forward backingchange.Plan,
	forwardProgress backingchange.Cutover, endpoint backingchange.ManagedEndpointAuthority,
	authority backingchange.ManagedPostgresRollbackAuthority, approval workexecution.Input, hostID string,
	progress backingchange.RollbackCutover, started PostgresRollbackStartedReport, startProof workexecution.Input,
) (backingendpoint.SealedManagedTransition, error) {
	var zero backingendpoint.SealedManagedTransition
	reverse, err := backingchange.OpenManagedPostgresRollbackAuthority(plan, forward, forwardProgress, endpoint,
		authority, approval, hostID)
	if err != nil {
		return zero, err
	}
	if progress.Validate(plan) != nil || progress.Pending == nil ||
		progress.Pending.Step != backingchange.SwitchToOriginal ||
		progress.Pending.After != startProof ||
		startProof.Validate() != nil ||
		progress.Pending.ExpectedEndpointEpoch != authority.Reverse.Before.Generation ||
		progress.Pending.EndpointEpoch != authority.Reverse.After.Generation ||
		!managedPostgresRollbackStartMatches(started, authority) {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL rollback switch requires the exact fenced candidate and acknowledged start",
		)
	}
	return reverse, nil
}

func managedPostgresRollbackStartMatches(
	started PostgresRollbackStartedReport,
	authority backingchange.ManagedPostgresRollbackAuthority,
) bool {
	original, fenced := started.Original, started.Candidate
	retained, current := authority.Original, authority.Current
	return started.GrantRevision > 0 &&
		fenced.ContainerID == current.Primary.ContainerID && fenced.StartedAt.Equal(current.Primary.StartedAt) &&
		fenced.Storage == current.PrimaryStorage && fenced.FinishedAt.After(current.Primary.StartedAt) &&
		!fenced.FinishedAt.After(original.StartedAt) &&
		original.ContainerID == retained.Primary.ContainerID && original.LocalImageID == retained.Primary.ImageID &&
		original.ArtifactSHA256 == retained.PrimaryArtifactSHA256 && original.Storage == retained.PrimaryStorage &&
		original.StartedAt.After(authority.OriginalStoppedAt) && !started.ObservedAt.Before(original.StartedAt) &&
		original.NetworkID == retained.UpstreamNetwork.DockerID && original.Address == authority.Reverse.After.Upstream.String() &&
		backupCheckpointHexID(original.EndpointID) && original.EndpointID != current.ConsumerEndpointID &&
		original.EndpointID != current.ProxyUpstreamEndpointID && original.EndpointID != current.PrimaryEndpointID
}
