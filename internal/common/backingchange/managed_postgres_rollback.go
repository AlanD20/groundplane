package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedPostgresRollbackAuthority seals the physical source and destination of
// a rollback separately from its logical plan. The retained original keeps its
// previous release and address, but the listener advances to a new epoch.
type ManagedPostgresRollbackAuthority struct {
	Plan              workexecution.Input               `json:"plan"`
	ForwardEndpoint   workexecution.Input               `json:"forward_endpoint"`
	OriginalFence     workexecution.Input               `json:"original_fence"`
	OriginalStoppedAt time.Time                         `json:"original_stopped_at"`
	Current           ManagedPostgresTopology           `json:"current"`
	Original          ManagedPostgresTopology           `json:"original"`
	Reverse           backingendpoint.ManagedTransition `json:"reverse"`
	Retirement        ManagedPostgresRollbackRetirement `json:"retirement,omitzero"`
}

// ManagedPostgresRollbackRetirement binds the exact forward writer isolation
// and its network identities to the later clean retirement receipt.
type ManagedPostgresRollbackRetirement struct {
	Isolation PostgresReplicationWriterFenceObservation `json:"isolation"`
	Proof     workexecution.Input                       `json:"proof"`
}

// Serving records the original endpoint disconnected at forward cutover.
func (retired ManagedPostgresRollbackRetirement) Serving() PostgresReplicationEndpoint {
	return retired.Isolation.Intent.Binding.Serving
}

// Private records the original endpoint retained for replication after isolation.
func (retired ManagedPostgresRollbackRetirement) Private() PostgresReplicationEndpoint {
	return retired.Isolation.Intent.Private
}

func CaptureManagedPostgresRollbackAuthority(
	plan RollbackPlan,
	forward Plan,
	cutover Cutover,
	endpoint ManagedEndpointAuthority,
	current, original ManagedPostgresTopology,
	stoppedAt time.Time,
	retirement ...ManagedPostgresRollbackRetirement,
) (ManagedPostgresRollbackAuthority, workexecution.Input, error) {
	var zero ManagedPostgresRollbackAuthority
	var noReference workexecution.Input
	if plan.ValidateForward(forward, cutover) != nil || plan.Mode != Managed ||
		len(cutover.Receipts) != verifyServingIndex+1 || cutover.Pending != nil ||
		!managedRollbackAddressPair(current, original, endpoint) ||
		!managedPostgresInstant(stoppedAt) || !stoppedAt.After(original.Primary.StartedAt) ||
		stoppedAt.Before(original.ObservedAt) ||
		current.Primary.ProjectID != forward.BackingProject || current.Primary.EnvironmentID != forward.Environment ||
		current.Primary.AppliedPlanID != forward.ID || !current.FollowsManagedHead(original) ||
		current.Route.Generation != plan.Request.EndpointEpoch ||
		current.Primary.DataVolumeID != plan.Candidate.VolumeID || original.Primary.DataVolumeID != plan.Request.Retained.VolumeID ||
		original.Primary.DataVolumeKey != endpoint.OriginalVolumeKey {
		return zero, noReference, invalidManagedPostgresRollbackAuthority()
	}
	var retired ManagedPostgresRollbackRetirement
	switch forward.Operation {
	case RestoreInstance, ReplaceWithDatabase:
		if len(retirement) != 0 || stoppedAt.After(current.Primary.StartedAt) {
			return zero, noReference, invalidManagedPostgresRollbackAuthority()
		}
	case ChangeRuntime:
		if len(retirement) != 1 || forward.PriorRuntime == nil {
			return zero, noReference, invalidManagedPostgresRollbackAuthority()
		}
		retired = retirement[0]
		fence := cutover.Receipts[fenceOriginalIndex]
		isolation, intent := retired.Isolation, retired.Isolation.Intent
		isolationProof, isolationErr := isolation.Reference()
		serving := retired.Serving()
		if isolationErr != nil || isolationProof != fence.Proof || intent.Effect != fence.Effect ||
			intent.Binding.Mode != Managed ||
			intent.Original.Target != original.Primary ||
			intent.Original.Storage != original.PrimaryStorage ||
			serving.Network != original.UpstreamNetwork.ID ||
			serving.NetworkID != original.UpstreamNetwork.DockerID ||
			serving.EndpointID != original.PrimaryEndpointID ||
			serving.Address != original.Route.Upstream ||
			stoppedAt.Before(isolation.ObservedAt) ||
			retired.Proof.Validate() != nil ||
			retired.Proof.ID != forward.ID ||
			retired.Proof == fence.Proof ||
			retired.Proof == cutover.Receipts[verifyServingIndex].Proof {
			return zero, noReference, invalidManagedPostgresRollbackAuthority()
		}
	default:
		return zero, noReference, invalidManagedPostgresRollbackAuthority()
	}
	rollback, err := plan.Reference()
	if err != nil {
		return zero, noReference, err
	}
	selectedEndpoint, err := endpoint.Reference(forward)
	if err != nil {
		return zero, noReference, err
	}
	originalRoute := original.Route
	originalRoute.Generation = current.Route.Generation + 1
	authority := ManagedPostgresRollbackAuthority{
		Plan: rollback, ForwardEndpoint: selectedEndpoint, OriginalFence: cutover.Receipts[fenceOriginalIndex].Proof,
		OriginalStoppedAt: stoppedAt, Current: current, Original: original, Retirement: retired,
		Reverse: backingendpoint.ManagedTransition{ServiceID: current.ServiceID, Port: current.Port,
			Before: current.Route, After: originalRoute},
	}
	if _, err := authority.Reverse.Seal(); err != nil {
		return zero, noReference, err
	}
	encoded, err := json.Marshal(authority)
	if err != nil {
		return zero, noReference, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(append([]byte("groundplane-managed-postgres-rollback-v1\n"), encoded...))
	return authority, workexecution.Input{ID: rollback.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

// OpenManagedPostgresRollbackAuthority independently re-derives the reverse
// switch and checks the same execution host and approval before any grant.
func OpenManagedPostgresRollbackAuthority(
	plan RollbackPlan,
	forward Plan,
	cutover Cutover,
	endpoint ManagedEndpointAuthority,
	authority ManagedPostgresRollbackAuthority,
	approved workexecution.Input,
	hostID string,
) (backingendpoint.SealedManagedTransition, error) {
	var retirement []ManagedPostgresRollbackRetirement
	if forward.Operation == ChangeRuntime {
		retirement = []ManagedPostgresRollbackRetirement{authority.Retirement}
	}
	expected, reference, err := CaptureManagedPostgresRollbackAuthority(plan, forward, cutover, endpoint,
		authority.Current, authority.Original, authority.OriginalStoppedAt, retirement...)
	if err != nil {
		return backingendpoint.SealedManagedTransition{}, err
	}
	if authority != expected || reference != approved || authority.Current.HostID != hostID {
		return backingendpoint.SealedManagedTransition{}, invalidManagedPostgresRollbackAuthority()
	}
	return authority.Reverse.Seal()
}

// FollowsManagedHead checks adjacent generations. Fresh provisioning records
// the initial desired head, and the first promotion records that same head
// as its predecessor. Subsequent promotions must advance the revision.
func (current ManagedPostgresTopology) FollowsManagedHead(original ManagedPostgresTopology) bool {
	return current.RenderGeneration == original.RenderGeneration+1 &&
		(current.OwnerHeadRevision > original.OwnerHeadRevision ||
			current.OwnerHeadRevision == original.OwnerHeadRevision && original.OwnerHeadRevision > 0 &&
				original.RenderGeneration == 1 && original.Route.Generation == 1 && current.Route.Generation == 2)
}

func managedRollbackAddressPair(current, original ManagedPostgresTopology, endpoint ManagedEndpointAuthority) bool {
	if _, err := current.Reference(endpoint.Plan.ID); err != nil {
		return false
	}
	if _, err := original.Reference(endpoint.Plan.ID); err != nil {
		return false
	}
	return current.ServiceID == endpoint.Transition.ServiceID && current.ServiceID == original.ServiceID &&
		current.HostID == endpoint.HostID && current.HostID == original.HostID &&
		current.Primary.ProjectID == original.Primary.ProjectID && current.Primary.EnvironmentID == original.Primary.EnvironmentID &&
		current.Proxy == endpoint.Proxy && current.Proxy == original.Proxy &&
		current.Port == endpoint.Transition.Port && current.Port == original.Port &&
		current.Route == endpoint.Transition.After && original.Route == endpoint.Transition.Before &&
		current.SpareIP == original.Route.Upstream && original.SpareIP == current.Route.Upstream &&
		current.ConsumerNetwork == endpoint.ConsumerNetwork && current.ConsumerNetwork == original.ConsumerNetwork &&
		current.ConsumerEndpointID == endpoint.ConsumerEndpointID && current.ConsumerEndpointID == original.ConsumerEndpointID &&
		current.ConsumerIP == endpoint.ConsumerIP && current.ConsumerIP == original.ConsumerIP &&
		current.UpstreamNetwork == endpoint.UpstreamNetwork && current.UpstreamNetwork == original.UpstreamNetwork &&
		current.UpstreamSubnet == original.UpstreamSubnet && current.ProxyUpstreamEndpointID == original.ProxyUpstreamEndpointID &&
		current.ProxyUpstreamIP == original.ProxyUpstreamIP &&
		current.Primary.ServiceID == endpoint.CandidateServiceID && current.Primary.ComposeName == endpoint.CandidateComposeName &&
		current.Primary.RenderGeneration == endpoint.CandidateRenderGeneration &&
		current.Primary.ServiceID != original.Primary.ServiceID && current.Primary.ContainerID != original.Primary.ContainerID &&
		current.Primary.DataVolumeID != original.Primary.DataVolumeID && current.Primary.DataVolumeKey != original.Primary.DataVolumeKey &&
		current.PrimaryStorage != original.PrimaryStorage && current.PrimaryEndpointID != original.PrimaryEndpointID
}

func invalidManagedPostgresRollbackAuthority() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback does not match the reviewed primary, retained storage and endpoint",
	)
}
