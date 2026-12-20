package backingservices

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PostgresRuntimeChangeReviewInput is assembled from a fixed Controller read
// and the authenticated observation of the serving primary.
type PostgresRuntimeChangeReviewInput struct {
	Work      etcd.PostgresRuntimeChangeWorkInput
	Primary   PostgresRuntimeChangePrimary
	Consumers backupplanning.InstanceRestoreConsumerSelection
}

type PostgresRuntimeChangeReviewSummary struct {
	ApplyAvailable                bool
	Approval                      workexecution.Input
	BackingProjectID              string
	BackingServiceID              string
	EnvironmentID                 string
	Mode                          change.ConnectionMode
	Maintenance                   bool
	ConnectionsReconnectAtCutover bool
	RollbackRequiresWriteDecision bool
	PriorVolumeID                 string
	CandidateVolumeID             string
	AffectedConsumers             []InstanceRestoreAffectedConsumer
	Config                        PostgresRuntimeChangeConfigDiff
}

type PreparedPostgresRuntimeChangeReview struct {
	Summary  PostgresRuntimeChangeReviewSummary
	approval workexecution.Input
	work     etcd.PostgresRuntimeChangeWorkInput
	ready    bool
}

// PreparePostgresRuntimeChangeReview binds the operator approval to the plan,
// prior applied artifact, exact consumer closure and reviewed replication
// policy. The native Work continues to use the plan reference.
func PreparePostgresRuntimeChangeReview(
	input PostgresRuntimeChangeReviewInput,
) (PreparedPostgresRuntimeChangeReview, error) {
	var zero PreparedPostgresRuntimeChangeReview
	work := input.Work
	plan, primary := work.Plan, input.Primary
	if plan.Operation != change.ChangeRuntime || plan.PriorRuntime == nil || work.ReadRevision <= 0 ||
		input.Consumers.ReadRevision != work.ReadRevision || len(work.ReviewGuards) == 0 || len(input.Consumers.Conditions) == 0 ||
		primary.Placement.ReadRevision != work.ReadRevision || primary.Placement.Identity.HostID != work.HostID ||
		primary.Source != work.Slot.Source || len(primary.Conditions) == 0 || (primary.Managed != nil) != (plan.Mode == change.Managed) ||
		ids.Validate(ids.KindHost, work.HostID) != nil || work.Bridge.Validate() != nil ||
		!work.BridgePool.IsValid() || !work.BridgePool.Contains(work.Bridge.Subnet.Addr()) || work.BridgePool.Bits() > work.Bridge.Subnet.Bits() ||
		work.Slot.AllocationNonce == ([16]byte{}) || work.Slot.MaximumRetainedWALBytes <= 0 || work.Slot.SeedTools.Validate() != nil ||
		work.ProtectedSetup.SourceConfigSHA256 != work.Slot.Source.ConfigHash {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	planRef, err := plan.Reference()
	if err != nil {
		return zero, err
	}
	if work.Approval != (workexecution.Input{}) && work.Approval != planRef {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	consumers, err := native.InstanceConsumerReference(plan.Consumers.ID, input.Consumers.Consumers)
	if err != nil {
		return zero, err
	}
	if consumers != plan.Consumers {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	prior, err := postgresRuntimeChangeReviewedPrimary(input)
	if err != nil {
		return zero, err
	}
	runtime, err := openReviewedPostgresRuntimeChange(work)
	if err != nil {
		return zero, err
	}
	workload := runtime.GetCompose().GetServices()[0]
	if runtime.GetImageReference() != work.ProtectedSetup.CandidateImage ||
		!backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) ||
		workload.GetImageOs() != work.Slot.SeedTools.Manifest.OS || workload.GetImageArchitecture() != work.Slot.SeedTools.Manifest.Architecture ||
		runtime.GetCompose().GetAuthorizedVolumeDir() != primary.Applied.GetAuthorizedVolumeDir() {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	config, err := postgresRuntimeChangeConfigDiff(primary.Applied, runtime)
	if err != nil {
		return zero, err
	}
	work.ReviewGuards, err = native.JoinPostgresCredentialReadConditions(
		work.ReviewGuards,
		primary.Conditions,
		input.Consumers.Conditions,
	)
	if err != nil {
		return zero, err
	}
	for _, guard := range work.ReviewGuards {
		if guard.ModRevision > work.ReadRevision {
			return zero, invalidPostgresRuntimeChangeReview()
		}
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(work.ReviewGuards, nil); err != nil {
		return zero, err
	}
	slices.SortFunc(
		work.ReviewGuards,
		func(left, right keyvalue.Condition) int { return strings.Compare(left.Key, right.Key) },
	)
	approval, err := postgresRuntimeChangeOperatorApproval(planRef, prior, work)
	if err != nil {
		return zero, err
	}
	work.Approval = planRef
	work.Plan.PriorRuntime = cloneInstanceRestoreReference(plan.PriorRuntime)
	work.Runtime = slices.Clone(work.Runtime)
	if work.Managed != nil {
		managed := *work.Managed
		work.Managed = &managed
	}
	affected := make([]InstanceRestoreAffectedConsumer, 0, len(input.Consumers.Consumers))
	for _, consumer := range input.Consumers.Consumers {
		affected = append(affected, InstanceRestoreAffectedConsumer{
			AttachID: consumer.AttachID, ServiceID: consumer.ServiceID, EnvironmentID: consumer.EnvironmentID,
			ProjectID: consumer.ProjectID, TenantID: consumer.TenantID,
		})
	}
	slices.SortFunc(affected, func(left, right InstanceRestoreAffectedConsumer) int {
		return strings.Compare(left.AttachID, right.AttachID)
	})
	ready := primary.Placement.BackingPostgresRuntimeChange &&
		(plan.Mode != change.Managed || primary.Placement.BackingPostgresManaged)
	return PreparedPostgresRuntimeChangeReview{
		approval: approval,
		work:     work,
		ready:    ready,
		Summary: PostgresRuntimeChangeReviewSummary{
			ApplyAvailable: ready,
			Approval:       approval, BackingProjectID: plan.BackingProject, BackingServiceID: plan.Service, EnvironmentID: plan.Environment,
			Mode: plan.Mode, Maintenance: plan.Maintenance,
			ConnectionsReconnectAtCutover: true, RollbackRequiresWriteDecision: true, PriorVolumeID: plan.PriorVolume,
			CandidateVolumeID: plan.CandidateVolume, AffectedConsumers: affected, Config: config,
		},
	}, nil
}

func postgresRuntimeChangeReviewedPrimary(input PostgresRuntimeChangeReviewInput) (string, error) {
	work, artifact := input.Work, input.Primary.Applied
	plan, pin := work.Plan, work.Slot.Source
	target := pin.Target
	source, err := pin.Reference(plan.PriorRuntime.ID)
	if err != nil || source.Runtime != *plan.PriorRuntime || source.VolumeID != plan.PriorVolume ||
		target.ProjectID != plan.BackingProject || target.EnvironmentID != plan.Environment ||
		target.RestartPolicy.Name != "unless-stopped" ||
		plan.Mode == change.Direct && target.ServiceID != plan.Service ||
		artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT || artifact.GetOwnerId() != plan.Environment {
		return "", invalidPostgresRuntimeChangeReview()
	}
	if err := executionplan.ValidateCapturedArtifact(target.AppliedPlanID, target.RenderGeneration, artifact); err != nil {
		return "", err
	}
	service, valid := postgresRuntimeChangeWorkload(artifact)
	if !valid || service.GetServiceId() != target.ServiceID || service.GetComposeName() != target.ComposeName ||
		service.GetExpectedReplicas() != 1 ||
		target.ImageID != service.GetImageReference() &&
			target.ImageID != "sha256:"+hex.EncodeToString(service.GetImageConfigDigest()) &&
			target.ImageID != "sha256:"+hex.EncodeToString(service.GetImageChildDigest()) &&
			target.ImageID != "sha256:"+hex.EncodeToString(service.GetImageIndexDigest()) ||
		!slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
			return volume.GetVolumeId() == target.DataVolumeID && volume.GetComposeName() == target.DataVolumeKey
		}) {
		return "", invalidPostgresRuntimeChangeReview()
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	defer clear(encoded)
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func openReviewedPostgresRuntimeChange(
	work etcd.PostgresRuntimeChangeWorkInput,
) (*agentpb.BackingInstanceRuntime, error) {
	switch work.Plan.Mode {
	case change.Direct:
		if work.Managed != nil || work.ManagedEndpointApproval != (workexecution.Input{}) ||
			work.DirectEndpoint == nil {
			return nil, invalidPostgresRuntimeChangeReview()
		}
		return executionplan.OpenBackingInstanceRuntime(work.Runtime, work.Plan)
	case change.Managed:
		if work.Managed == nil || work.DirectEndpoint != nil {
			return nil, invalidPostgresRuntimeChangeReview()
		}
		return executionplan.OpenManagedPostgresPreparation(
			work.Plan,
			*work.Managed,
			work.ManagedEndpointApproval,
			work.HostID,
			work.Runtime,
		)
	default:
		return nil, invalidPostgresRuntimeChangeReview()
	}
}

func postgresRuntimeChangeOperatorApproval(plan workexecution.Input, primaryDigest string,
	work etcd.PostgresRuntimeChangeWorkInput,
) (workexecution.Input, error) {
	body, err := json.Marshal(struct {
		Version         string                                         `json:"version"`
		Plan            workexecution.Input                            `json:"plan"`
		PrimarySHA256   string                                         `json:"primary_sha256"`
		HostID          string                                         `json:"host_id"`
		ManagedEndpoint workexecution.Input                            `json:"managed_endpoint"`
		Slot            native.PostgresReplicationSlotReview           `json:"slot"`
		Bridge          change.PostgresReplicationBridgeTopology       `json:"bridge"`
		BridgePool      netip.Prefix                                   `json:"bridge_pool"`
		ProtectedSetup  native.PostgresReplicationProtectedSetupReview `json:"protected_setup"`
		Conditions      []keyvalue.Condition                           `json:"conditions"`
	}{
		Version: "postgres-runtime-change-review-v1", Plan: plan, PrimarySHA256: primaryDigest, HostID: work.HostID,
		ManagedEndpoint: work.ManagedEndpointApproval, Slot: work.Slot, Bridge: work.Bridge, BridgePool: work.BridgePool,
		ProtectedSetup: work.ProtectedSetup, Conditions: work.ReviewGuards,
	})
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(body)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(canonical)
	return workexecution.Input{ID: plan.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

// Confirm returns the exact reviewed input for native preparation of the
// accepted Task. Controller re-review precedes this comparison.
func (review *PreparedPostgresRuntimeChangeReview) Confirm(
	approval workexecution.Input,
	accepted workqueue.TaskSnapshot,
	at time.Time,
) (etcd.PostgresRuntimeChangeWorkInput, error) {
	if review == nil || approval.Validate() != nil || approval != review.approval ||
		accepted.Revision <= 0 || !accepted.Task.PendingPreparation() || accepted.Task.Actor != workexecution.OperatorActor ||
		accepted.Task.Action != workexecution.ActionUpdate || accepted.Task.Stop != nil ||
		accepted.Task.TargetID != review.work.Plan.BackingProject ||
		accepted.Task.Scope != (workexecution.Scope{ProjectID: review.work.Plan.BackingProject, EnvironmentID: review.work.Plan.Environment}) ||
		!backupruntime.ValidBackupRuntimeInstant(
			at,
		) || at.Before(accepted.Task.UpdatedAt) || !at.Before(accepted.Task.Deadline) {
		return etcd.PostgresRuntimeChangeWorkInput{}, invalidPostgresRuntimeChangeReview()
	}
	work := review.work
	work.Accepted, work.PreparedAt = accepted, at
	work.Plan.PriorRuntime = cloneInstanceRestoreReference(work.Plan.PriorRuntime)
	work.Runtime, work.ReviewGuards = slices.Clone(work.Runtime), slices.Clone(work.ReviewGuards)
	if work.Managed != nil {
		managed := *work.Managed
		work.Managed = &managed
	}
	return work, nil
}

func (review *PreparedPostgresRuntimeChangeReview) ClearRuntimeInputs() {
	clear(review.work.Runtime)
	review.work.Runtime = nil
}

func invalidPostgresRuntimeChangeReview() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL runtime change requires matching reviewed primary, configuration, consumers and replication authority",
	)
}
