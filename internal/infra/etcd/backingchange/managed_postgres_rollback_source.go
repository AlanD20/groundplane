package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedPostgresRollbackSource reopens the exact published forward candidate
// and the cleanly fenced predecessor while the same stable endpoint is
// current. Conditions protect that evidence for a later rollback admission.
type ManagedPostgresRollbackSource struct {
	ReadRevision              int64
	ForwardAttempt            AttemptRef
	ForwardTask               workqueue.TaskSnapshot
	Plan                      change.RollbackPlan
	Forward                   change.Plan
	Cutover                   change.Cutover
	Current                   change.ManagedPostgresTopology
	Original                  change.ManagedPostgresTopology
	Endpoint                  change.ManagedEndpointAuthority
	Switch                    change.ManagedEndpointSwitchReport
	Serving                   executionplan.PostgresServingObservation
	TerminalProof             workexecution.Input
	RetirementProof           workexecution.Input
	OriginalFence             PostgresFencePresent
	Authority                 change.ManagedPostgresRollbackAuthority
	Approval                  workexecution.Input
	OriginalPostgres          backingpostgresruntime.Record
	OriginalApplied           environmentprojection.EnvironmentComposeProjection
	OriginalDesired           environmentprojection.EnvironmentDesiredInput
	Conditions                []keyvalue.Condition
	replacementAccessRevision int64
	replicationCleanup        *change.PostgresRollbackReplicationCleanup
}

// ReadManagedPostgresRollback is review-only. It requires the public Task and
// exact resulting installation and derives the endpoint epoch from durable
// serving evidence. Its caller cannot select a different generation.
func (repository *Repository) ReadManagedPostgresRollback(ctx context.Context, projectID, taskID, reviewID string,
	discardCandidateWrites bool,
) (ManagedPostgresRollbackSource, error) {
	var zero ManagedPostgresRollbackSource
	ref, revision, err := repository.readSuccessfulPostgresRollbackAttempt(ctx, projectID, taskID)
	if err != nil {
		return zero, err
	}
	return repository.readManagedPostgresRollback(ctx, ref, revision, reviewID, discardCandidateWrites)
}

func (repository *Repository) readManagedPostgresRollback(ctx context.Context, ref AttemptRef, revision int64,
	reviewID string, discardCandidateWrites bool,
) (ManagedPostgresRollbackSource, error) {
	var zero ManagedPostgresRollbackSource
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	forward, terminal := loaded.state.Plan, loaded.view.Attempt
	if forward.Mode != change.Managed || !change.IsPostgresRollbackSourceOperation(forward.Operation) ||
		forward.PriorRuntime == nil ||
		terminal.Attempt.Outcome != workexecution.Succeeded ||
		terminal.Attempt.FinishedAt == nil ||
		terminal.Attempt.Result == nil {
		return zero, invalidManagedPostgresRollbackSource()
	}
	forwardEvidence, err := repository.readManagedPostgresRollbackForwardEvidence(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	witness, serving := forwardEvidence.witness, forwardEvidence.serving
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if endpoint.started != witness.Observation.Candidate ||
		!endpoint.report.Observation.Converged(serving.ObservedEndpointEpoch) {
		return zero, invalidManagedPostgresRollbackSource()
	}
	authority, _, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	installed, err := repository.readManagedPostgresRollbackInstallation(
		ctx,
		ref,
		loaded,
		authority,
		witness.Observation,
	)
	if err != nil {
		return zero, err
	}
	if installed.Installation.Topology.ConfigSHA256 != endpoint.report.ConfigSHA256 {
		return zero, invalidManagedPostgresRollbackSource()
	}
	rollback, err := change.PlanRollback(forward, loaded.state.Cutover, change.RollbackRequest{
		ID:                     reviewID,
		Retained:               change.RuntimeGeneration{Runtime: *forward.PriorRuntime, VolumeID: forward.PriorVolume},
		EndpointEpoch:          installed.Installation.Topology.Route.Generation,
		DiscardCandidateWrites: discardCandidateWrites,
	})
	if err != nil {
		return zero, err
	}
	source := ManagedPostgresRollbackSource{
		ReadRevision:       revision,
		ForwardAttempt:     ref,
		ForwardTask:        loaded.view.Work.Task,
		Plan:               rollback,
		Forward:            forward,
		Cutover:            loaded.state.Cutover,
		Current:            installed.Installation.Topology,
		Original:           installed.Previous.Topology,
		Endpoint:           authority,
		Switch:             endpoint.report,
		Serving:            witness.Observation,
		TerminalProof:      *terminal.Attempt.Result,
		replicationCleanup: forwardEvidence.cleanup,
	}
	history, publicationGuards := forwardEvidence.history, forwardEvidence.guards
	var retired []change.ManagedPostgresRollbackRetirement
	if forward.Operation.ReplacesFromRecoveryPoint() {
		var legacyGuards []keyvalue.Condition
		history, legacyGuards, err = repository.readManagedPostgresRollbackPublication(
			ctx,
			source,
			witness,
			serving.Proof,
			terminal,
		)
		if err != nil {
			return zero, err
		}
		publicationGuards = append(publicationGuards, legacyGuards...)
	} else {
		if forwardEvidence.current.LocalImageID != source.Current.Primary.ImageID ||
			managedRollbackArtifactSHA(forwardEvidence.current.Artifact) != source.Current.PrimaryArtifactSHA256 ||
			forwardEvidence.managedEndpoint != source.Endpoint {
			return zero, invalidManagedPostgresRollbackSource()
		}
		retired = []change.ManagedPostgresRollbackRetirement{forwardEvidence.retirement}
		source.RetirementProof = forwardEvidence.retirement.Proof
	}
	defer func() {
		clear(history.OriginalRuntime)
		clear(history.OriginalPostgres)
		clear(history.OriginalApplied)
	}()
	source.OriginalApplied, source.OriginalPostgres, err = openManagedPostgresRollbackOriginal(history, source)
	if err != nil {
		return zero, err
	}
	fence, retainedGuards, err := repository.readManagedPostgresRollbackRetained(
		ctx, source, terminal.Revision, source.TerminalProof, forwardEvidence.retired)
	if err != nil {
		return zero, err
	}
	source.OriginalFence = fence
	source.Authority, source.Approval, err = change.CaptureManagedPostgresRollbackAuthority(rollback, forward,
		source.Cutover, source.Endpoint, source.Current, source.Original, fence.FinishedAt, retired...)
	if err != nil {
		return zero, err
	}
	desired, found, err := blueprints.ReadDesiredInputRevision(
		ctx,
		repository.store,
		forward.Environment,
		history.OriginalDesiredID,
		revision,
	)
	if err != nil {
		return zero, err
	}
	if !found || history.OriginalDesiredRev <= 0 || history.OriginalDesiredRev >= terminal.Revision ||
		desired.Revision != history.OriginalDesiredRev || desired.Record.RevisionID != history.OriginalDesiredID ||
		desired.Record.RenderGeneration != source.Original.RenderGeneration {
		return zero, invalidManagedPostgresRollbackSource()
	}
	source.OriginalDesired = desired.Record
	accessGuards, err := repository.verifyPostgresLogicalRollbackAccess(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	if forward.Operation == change.ReplaceWithDatabase {
		source.replacementAccessRevision = terminal.Revision
	}
	guards := slices.Concat(
		loaded.guards(ref),
		endpoint.guards,
		installed.Conditions,
		publicationGuards,
		retainedGuards,
		accessGuards,
	)
	source.Conditions, err = keyvalue.MergeExactGuards(guards, []keyvalue.Condition{
		authorityGuard,
		{
			Key:         blueprints.EnvironmentBlueprintRootKey(forward.Environment, history.OriginalDesiredID),
			ModRevision: history.OriginalDesiredRev,
		},
	})
	if err != nil {
		return zero, err
	}
	return source, nil
}

type managedPostgresRollbackForwardEvidence struct {
	witness         storedPostgresServing
	serving         change.Receipt
	history         PostgresServingPublication
	current         backingpostgresruntime.Record
	managedEndpoint change.ManagedEndpointAuthority
	retired         *executionplan.PostgresReplicationOriginalRetired
	retirement      change.ManagedPostgresRollbackRetirement
	cleanup         *change.PostgresRollbackReplicationCleanup
	guards          []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresRollbackForwardEvidence(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (managedPostgresRollbackForwardEvidence, error) {
	var zero managedPostgresRollbackForwardEvidence
	if loaded.state.Plan.Operation.ReplacesFromRecoveryPoint() {
		witness, serving, guards, err := repository.readVerifiedPostgresServing(
			ctx,
			ref,
			loaded.view.Work.ReadRevision,
			loaded,
		)
		if err != nil {
			return zero, err
		}
		if *loaded.view.Attempt.Attempt.Result != serving.Proof {
			return zero, invalidManagedPostgresRollbackSource()
		}
		return managedPostgresRollbackForwardEvidence{witness: witness, serving: serving, guards: guards}, nil
	}
	published, err := repository.readPostgresReplicationRollbackPublication(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	receipt := published.Runtime.RuntimeChange
	if receipt == nil || receipt.ManagedEndpoint == nil {
		return zero, invalidManagedPostgresRollbackSource()
	}
	grant, history := receipt.RestartGrant, published.History
	if grant.Validate() != nil {
		return zero, invalidManagedPostgresRollbackSource()
	}
	return managedPostgresRollbackForwardEvidence{
		witness: storedPostgresServing{AttemptID: ref.AttemptID, GrantRevision: receipt.VerifyServingGrantRevision,
			Observation: grant.OriginalGrant.Basis.Serving},
		serving:         loaded.state.Cutover.Receipts[5],
		current:         published.Current,
		managedEndpoint: *receipt.ManagedEndpoint,
		history: PostgresServingPublication{
			OriginalPostgres:   history.OriginalPostgres,
			OriginalApplied:    history.OriginalApplied,
			OriginalDesiredID:  history.OriginalDesiredID,
			OriginalDesiredRev: history.OriginalDesiredRev,
		},
		retired: &grant.OriginalRetired,
		retirement: change.ManagedPostgresRollbackRetirement{
			Isolation: grant.OriginalGrant.Basis.Fence, Proof: grant.OriginalRetiredProof},
		cleanup: published.Cleanup,
		guards:  published.Conditions,
	}, nil
}

func (repository *Repository) readManagedPostgresRollbackInstallation(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	serving executionplan.PostgresServingObservation,
) (backingrecords.ManagedPostgresInstallationSnapshot, error) {
	var zero backingrecords.ManagedPostgresInstallationSnapshot
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return zero, errs.New(errs.KindInternal, "Managed PostgreSQL Backing Service owner storage is unavailable")
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return zero, err
	}
	plan := loaded.state.Plan
	owner, err := owners.ReadBackupOwner(ctx, plan.BackingProject, loaded.view.Work.ReadRevision)
	if err != nil {
		return zero, err
	}
	installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	if installed.PromotionRevision != loaded.view.Attempt.Revision ||
		installed.Installation.PromotionTaskID != ref.TaskID || owner.EnvironmentID != plan.Environment ||
		owner.ServiceID != plan.Service || installed.Previous == nil || installed.Previous.Revision <= 0 ||
		installed.Previous.Revision >= loaded.state.LockRevision {
		return zero, invalidManagedPostgresRollbackSource()
	}
	if installed.Installation.RecoveryTaskID == "" {
		if installed.Revision != installed.PromotionRevision ||
			!matchesManagedPostgresRollbackTopology(plan, authority, ref.Executor.HostID, installed, serving) {
			return zero, invalidManagedPostgresRollbackSource()
		}
		return installed, nil
	}
	promoted, err := backingrecords.ReadManagedPostgresTerminalPromotion(ctx, repository.store, plan.BackingProject,
		loaded.view.Attempt, loaded.view.Work.ReadRevision)
	if err != nil || promoted.Authority != authority ||
		!matchesManagedPostgresRefreshedRollback(plan, ref.Executor.HostID, installed, promoted, serving) {
		return zero, invalidManagedPostgresRollbackSource()
	}
	installed.Conditions, err = keyvalue.MergeExactGuards(
		installed.Conditions,
		[]keyvalue.Condition{promoted.Condition},
	)
	if err != nil {
		return zero, err
	}
	return installed, nil
}

func matchesManagedPostgresRefreshedRollback(
	plan change.Plan,
	hostID string,
	installed backingrecords.ManagedPostgresInstallationSnapshot,
	promoted backingrecords.ManagedPostgresTerminalPromotion,
	serving executionplan.PostgresServingObservation,
) bool {
	if installed.Installation.RecoveryTaskID == "" || installed.Revision <= installed.PromotionRevision ||
		installed.Previous == nil || *installed.Previous != promoted.Previous {
		return false
	}
	originalPromotion := backingrecords.ManagedPostgresInstallationSnapshot{
		Installation: backingrecords.ManagedPostgresInstallation{
			Topology: promoted.Topology,
		},
		Previous: &promoted.Previous,
	}
	if !matchesManagedPostgresRollbackTopology(plan, promoted.Authority, hostID, originalPromotion, serving) {
		return false
	}
	current, original := installed.Installation.Topology, promoted.Topology
	if !current.Primary.StartedAt.After(original.Primary.StartedAt) || !current.ObservedAt.After(original.ObservedAt) {
		return false
	}
	current.Primary.StartedAt, current.PrimaryEndpointID, current.ObservedAt =
		original.Primary.StartedAt, original.PrimaryEndpointID, original.ObservedAt
	return current == original
}

func matchesManagedPostgresRollbackTopology(plan change.Plan, authority change.ManagedEndpointAuthority, hostID string,
	installed backingrecords.ManagedPostgresInstallationSnapshot, serving executionplan.PostgresServingObservation,
) bool {
	current, previous := installed.Installation.Topology, installed.Previous
	if plan.PriorRuntime == nil || previous == nil {
		return false
	}
	old, started := previous.Topology, serving.Candidate
	if plan.Operation == change.ChangeRuntime {
		reference, err := old.Reference(old.Primary.AppliedPlanID)
		if err != nil || reference != previous.Reference {
			return false
		}
	} else if previous.Reference != *plan.PriorRuntime {
		return false
	}
	primary := current.Primary
	return old.HostID == hostID && current.HostID == hostID && old.Route == authority.Transition.Before &&
		current.Route == authority.Transition.After && current.Route.Generation == plan.EndpointEpoch+1 &&
		old.Proxy == authority.Proxy && current.Proxy == authority.Proxy && current.SpareIP == old.Route.Upstream &&
		current.ConsumerNetwork == authority.ConsumerNetwork && current.UpstreamNetwork == authority.UpstreamNetwork &&
		old.ConsumerNetwork == current.ConsumerNetwork && old.UpstreamNetwork == current.UpstreamNetwork &&
		old.ConsumerEndpointID == current.ConsumerEndpointID && old.ConsumerIP == current.ConsumerIP &&
		old.ProxyUpstreamEndpointID == current.ProxyUpstreamEndpointID && old.ProxyUpstreamIP == current.ProxyUpstreamIP &&
		old.UpstreamSubnet == current.UpstreamSubnet && old.Primary.DataVolumeID == plan.PriorVolume &&
		old.Primary.DataVolumeKey == authority.OriginalVolumeKey && primary.DataVolumeID == plan.CandidateVolume &&
		primary.ServiceID == authority.CandidateServiceID && primary.ComposeName == authority.CandidateComposeName &&
		primary.RenderGeneration == authority.CandidateRenderGeneration && primary.ContainerID == started.Prepared.ContainerID &&
		primary.ImageID == started.Prepared.LocalImageID && primary.StartedAt.Equal(started.StartedAt) &&
		current.PrimaryEndpointID == started.EndpointID && current.PrimaryArtifactID == started.Prepared.ArtifactID &&
		current.PrimaryStorage == (change.PostgresStorageIdentity{Device: started.Prepared.DataDevice, Inode: started.Prepared.DataInode}) &&
		current.ObservedAt.Equal(serving.ObservedAt)
}

func (repository *Repository) readManagedPostgresRollbackPublication(
	ctx context.Context,
	source ManagedPostgresRollbackSource,
	witness storedPostgresServing,
	proof workexecution.Input,
	terminal workqueue.AttemptSnapshot,
) (PostgresServingPublication, []keyvalue.Condition, error) {
	var zero PostgresServingPublication
	plan, ref, revision := source.Forward, source.ForwardAttempt, source.ReadRevision
	keys := []string{
		PostgresServingPublicationKey(ref.WorkID),
		backingpostgresruntime.Key(plan.Environment, plan.Service),
		environmentprojection.EnvironmentComposeProjectionStorageKey(
			plan.Environment,
		),
		blueprints.EnvironmentBlueprintHeadKey(plan.Environment),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.ModRevision != terminal.Revision {
			return zero, nil, invalidManagedPostgresRollbackSource()
		}
		guards[index] = keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision}
	}
	history, err := decode[PostgresServingPublication](postgresServingPublicationKind, rows[0], keys[0], revision)
	if err != nil || rows[0].Version != 1 || history.Attempt != ref || history.ServiceID != plan.Service ||
		history.ServingProof != proof || len(history.OriginalRuntime) == 0 || len(history.OriginalAbsence) != 0 ||
		history.OriginalPostgresRev <= 0 || history.OriginalPostgresRev >= terminal.Revision ||
		history.OriginalAppliedRev <= 0 || history.OriginalAppliedRev >= terminal.Revision {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	current, err := backingpostgresruntime.Decode(rows[1].Value)
	if err != nil || current.Restore == nil || current.Restore.Restore == nil ||
		current.Restore.Restore.ManagedEndpoint == nil ||
		*current.Restore.Restore.ManagedEndpoint != source.Endpoint ||
		current.Restore.Restore.Witness != witness ||
		current.EnvironmentID != plan.Environment ||
		current.ServiceID != plan.Service ||
		!workexecution.SameAssignment(current.Restore.Attempt, terminal.Attempt) ||
		current.LocalImageID != source.Current.Primary.ImageID ||
		managedRollbackArtifactSHA(current.Artifact) != source.Current.PrimaryArtifactSHA256 {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(rows[2].Value)
	if err != nil || applied.RevisionID != ref.TaskID || applied.EnvironmentID != plan.Environment ||
		applied.RenderGeneration != source.Current.RenderGeneration || !bytes.Equal(applied.ComposeArtifact, current.Artifact) {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	head, err := idempotency.DecodeTaskReference(rows[3].Value)
	if err != nil || head != applied.RevisionID {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	return history, guards, nil
}

func openManagedPostgresRollbackOriginal(history PostgresServingPublication, source ManagedPostgresRollbackSource) (
	environmentprojection.EnvironmentComposeProjection, backingpostgresruntime.Record, error,
) {
	var zeroApplied environmentprojection.EnvironmentComposeProjection
	var zeroRuntime backingpostgresruntime.Record
	plan, original := source.Forward, source.Original
	if plan.Operation.ReplacesFromRecoveryPoint() {
		captured, err := executionplan.OpenManagedPostgresPredecessor(plan, source.Endpoint, history.OriginalRuntime)
		if err != nil || captured != original {
			return zeroApplied, zeroRuntime, invalidManagedPostgresRollbackSource()
		}
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(history.OriginalApplied)
	if err != nil || applied.EnvironmentID != plan.Environment || applied.RevisionID != history.OriginalDesiredID ||
		applied.RenderGeneration != original.RenderGeneration || len(applied.DesiredServices) != 1 ||
		applied.DesiredServices[0].Desired.ID != plan.Service || applied.DesiredServices[0].BackingNetworkID != original.ConsumerNetwork.ID ||
		(plan.Operation == change.ReplaceWithDatabase && !logicalPostgresAdditionalMountsReadOnly(applied, original.Primary.DataVolumeID)) ||
		managedRollbackArtifactSHA(applied.ComposeArtifact) != original.PrimaryArtifactSHA256 {
		return zeroApplied, zeroRuntime, invalidManagedPostgresRollbackSource()
	}
	postgres, err := backingpostgresruntime.Decode(history.OriginalPostgres)
	if err != nil || postgres.ServiceID != plan.Service || postgres.EnvironmentID != plan.Environment ||
		postgres.LocalImageID != original.Primary.ImageID || !bytes.Equal(postgres.Artifact, applied.ComposeArtifact) {
		return zeroApplied, zeroRuntime, invalidManagedPostgresRollbackSource()
	}
	artifact, workload, err := backingpostgresruntime.Select(postgres)
	if err != nil || artifact.GetArtifactId() != original.PrimaryArtifactID ||
		artifact.GetAuthorizedVolumeDir() == "" ||
		workload.GetServiceId() != original.Primary.ServiceID ||
		workload.GetComposeName() != original.Primary.ComposeName {
		return zeroApplied, zeroRuntime, invalidManagedPostgresRollbackSource()
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, workload)
	if err != nil || socket == nil {
		return zeroApplied, zeroRuntime, invalidManagedPostgresRollbackSource()
	}
	if err := validateRetainedManagedPostgresVolumes(applied, artifact, original.Primary); err != nil {
		return zeroApplied, zeroRuntime, err
	}
	return applied, postgres, nil
}

func managedRollbackArtifactSHA(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func invalidManagedPostgresRollbackSource() error {
	return conflict(
		"Managed PostgreSQL rollback requires its still-current serving publication and exact fenced predecessor",
	)
}
