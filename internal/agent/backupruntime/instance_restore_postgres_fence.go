package backupruntime

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

type PostgresInstanceFenceBinding struct {
	Attempt       workexecution.Attempt
	Effect        backingchange.Effect
	GrantRevision int64
	Candidate     backingchange.Receipt
}

type PostgresInstanceFenceMutation struct {
	Binding PostgresInstanceFenceBinding
	Action  backingfence.Action
	Target  backingchange.FenceTarget
	Storage backingchange.PostgresStorageIdentity
}

type PostgresInstanceFenceObservation struct {
	Binding    PostgresInstanceFenceBinding
	ObservedAt time.Time
	Original   *backingfence.Observation
	Absence    *backingfence.AbsenceReceipt
	Storage    backingchange.PostgresStorageIdentity
}

type PostgresInstanceFenceDependencies struct {
	// Record authorizes a single exact pending action durably. It must reject
	// unresolved prior effects while their original call may still be in flight.
	Record func(context.Context, PostgresInstanceFenceMutation) error
	// AbsenceInput is the canonical common proof sealed by Plan.PriorAbsence.
	// Only the missing-primary path accepts it and always reruns the census.
	AbsenceInput []byte
	// DormantCandidate is the persisted observation accepted by VerifyCandidate.
	// DormantRuntime reopens that exact observation before the current census.
	DormantCandidate *executionplan.DormantBackingCandidate
	DormantRuntime   PostgresDormantRuntime
}

type postgresInstanceFenceEngine interface {
	Fence(context.Context, backingfence.Target, backingfence.RecordMutation) (backingfence.Observation, error)
	ProveDirectAbsence(
		context.Context,
		backingfence.AbsenceTarget,
		backingfence.DormantCandidate,
	) (backingfence.AbsenceReceipt, error)
}

// FenceDirectPostgresPredecessor runs under the caller's exclusive Backing
// Service lifecycle claim, with the accepted VerifyCandidate receipt and an
// authenticated FenceOriginal grant. It proves runtime exclusion for an exact
// Direct historical RestoreInstance. It does not publish an endpoint, start a
// candidate, or attest a data catch-up position.
func FenceDirectPostgresPredecessor(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt, effect backingchange.Effect, revision int64, candidate backingchange.Receipt,
	volumeRoot string, dependencies PostgresInstanceFenceDependencies,
) (_ PostgresInstanceFenceObservation, resultErr error) {
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return PostgresInstanceFenceObservation{}, err
	}
	if !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Attempt.StartedAt != nil &&
			(started.StartedAt == nil || !bound.Attempt.StartedAt.Equal(*started.StartedAt)) ||
		bound.Attempt.FinishedAt != nil || !postgres16protocol.ValidDatabaseImage(bound.Runtime.GetImageReference()) {
		return PostgresInstanceFenceObservation{}, invalidPostgresInstanceFence()
	}
	binding := PostgresInstanceFenceBinding{
		Attempt:       started,
		Effect:        effect,
		GrantRevision: revision,
		Candidate:     candidate,
	}
	cut, err := preparePostgresInstanceFence(
		ctx,
		binding,
		bound,
		assignment.GetPriorRuntimeInput(),
		volumeRoot,
		dependencies,
		time.Now(),
	)
	if err != nil {
		return PostgresInstanceFenceObservation{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if cut.dormant != nil {
		wire := executionplan.EncodeDormantBackingCandidate(*dependencies.DormantCandidate)
		if _, err := observeRetainedDormantPostgresCandidate(ctx, assignment, bound, wire, dependencies.DormantRuntime); err != nil {
			return PostgresInstanceFenceObservation{}, err
		}
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return PostgresInstanceFenceObservation{}, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return cut.fence(
		ctx,
		engine,
		dependencies.Record,
		func(ctx context.Context, target backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error) {
			observed, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, target)
			return backingchange.PostgresStorageIdentity{Device: observed.Device, Inode: observed.Inode}, err
		},
	)
}

type preparedPostgresInstanceFence struct {
	binding         PostgresInstanceFenceBinding
	target          *backingchange.FenceTarget
	expectedStorage backingchange.PostgresStorageIdentity
	absence         *backingfence.AbsenceTarget
	dormant         *backingfence.DormantCandidate
}

func preparePostgresInstanceFence(
	ctx context.Context,
	binding PostgresInstanceFenceBinding,
	bound executionplan.BoundBackingChange,
	prior []byte,
	volumeRoot string,
	dependencies PostgresInstanceFenceDependencies,
	at time.Time,
) (preparedPostgresInstanceFence, error) {
	var zero preparedPostgresInstanceFence
	plan := bound.Plan
	if ctx == nil || plan.Mode != backingchange.Direct || !plan.Operation.ReplacesFromRecoveryPoint() ||
		validatePostgresInstanceFenceBinding(plan, binding, at) != nil {
		return zero, invalidPostgresInstanceFence()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	composition := bound.Runtime.GetCompose()
	volumeDir, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil || volumeDir != composition.GetAuthorizedVolumeDir() {
		return zero, invalidPostgresInstanceFence()
	}
	result := preparedPostgresInstanceFence{binding: binding}
	if plan.PriorRuntime == nil {
		sealed, err := executionplan.OpenBackingInstanceAbsence(
			dependencies.AbsenceInput,
			plan,
			binding.Attempt.Executor.HostID,
			volumeRoot,
		)
		if err != nil {
			return zero, err
		}
		if !directPostgresFenceNetworkMatches(composition, plan.Service, sealed.ConsumerNetworkID) {
			return zero, invalidPostgresInstanceFence()
		}
		census := postgresInstanceFenceAbsenceTarget(sealed)
		dormant, err := postgresInstanceFenceDormantTarget(
			binding.Candidate,
			bound,
			census.PriorContainerID,
			dependencies,
		)
		if err != nil {
			return zero, err
		}
		result.absence = &census
		result.dormant = &dormant
		return result, nil
	}
	if dependencies.Record == nil || len(dependencies.AbsenceInput) != 0 {
		return zero, invalidPostgresInstanceFence()
	}
	predecessor, err := executionplan.OpenBackingInstancePredecessor(
		prior,
		plan,
		binding.Attempt.Executor.HostID,
		volumeRoot,
	)
	if err != nil {
		return zero, err
	}
	if predecessor.Target.Engine != backingchange.Postgres ||
		!directPostgresFenceNetworkMatches(composition, plan.Service, predecessor.ConsumerNetworkID) {
		return zero, invalidPostgresInstanceFence()
	}
	result.target = &predecessor.Target
	return result, nil
}

func postgresInstanceFenceDormantTarget(
	receipt backingchange.Receipt,
	bound executionplan.BoundBackingChange,
	priorID string,
	dependencies PostgresInstanceFenceDependencies,
) (backingfence.DormantCandidate, error) {
	var zero backingfence.DormantCandidate
	candidate := dependencies.DormantCandidate
	if candidate == nil || dependencies.DormantRuntime == nil || candidate.ContainerID == priorID ||
		!matchesDormantPostgresInput(*candidate, bound) {
		return zero, invalidPostgresInstanceFence()
	}
	generation, err := candidate.Generation()
	if err != nil || generation != receipt.Observed || generation.Runtime != receipt.Proof {
		return zero, invalidPostgresInstanceFence()
	}
	artifact := bound.Runtime.GetCompose()
	for _, volume := range artifact.GetVolumes() {
		if volume.GetVolumeId() == candidate.DataVolumeID && volume.GetDockerName() == candidate.DataDockerName {
			return backingfence.DormantCandidate{ContainerID: candidate.ContainerID, ImageID: candidate.LocalImageID,
				ComposeName: artifact.GetServices()[0].GetComposeName(), AppliedPlanID: bound.Plan.ID,
				RenderGeneration: bound.Runtime.GetRenderGeneration(), ConfigSHA256: candidate.ConfigSHA256,
				Volume: backingfence.AbsenceVolume{ID: volume.GetVolumeId(), Key: volume.GetComposeName()}}, nil
		}
	}
	return zero, invalidPostgresInstanceFence()
}

func directPostgresFenceNetworkMatches(artifact *agentpb.ComposeArtifact, serviceID, networkID string) bool {
	dockerName, err := networkname.New(networkID)
	if err != nil || len(artifact.GetServices()) != 1 || len(artifact.GetNetworks()) != 0 {
		return false
	}
	var document struct {
		Services map[string]struct {
			NetworkMode string `yaml:"network_mode"`
			Ports       []yaml.Node
			Networks    map[string]struct{ Aliases []string }
		}
		Networks map[string]struct {
			Name     string
			External bool
		}
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil || len(document.Services) != 1 ||
		len(document.Networks) != 1 {
		return false
	}
	workload := document.Services[artifact.GetServices()[0].GetComposeName()]
	if len(workload.Networks) != 1 || workload.NetworkMode != "" || len(workload.Ports) != 0 {
		return false
	}
	for network, attachment := range workload.Networks {
		definition := document.Networks[network]
		return definition.External && definition.Name == dockerName &&
			slices.Contains(attachment.Aliases, backingendpoint.New(serviceID))
	}
	return false
}

func validatePostgresInstanceFenceBinding(
	plan backingchange.Plan,
	binding PostgresInstanceFenceBinding,
	at time.Time,
) error {
	attempt := binding.Attempt
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		binding.GrantRevision <= 0 {
		return invalidPostgresInstanceFence()
	}
	current, err := plan.NewCutover(attempt.Input)
	if err != nil {
		return err
	}
	current, err = current.Begin(plan)
	if err != nil {
		return err
	}
	current, err = current.Acknowledge(plan, binding.Candidate)
	if err != nil {
		return err
	}
	current, err = current.Begin(plan)
	if err != nil {
		return err
	}
	if current.Pending == nil || *current.Pending != binding.Effect ||
		current.Pending.Step != backingchange.FenceOriginal {
		return invalidPostgresInstanceFence()
	}
	return nil
}

func postgresInstanceFenceAbsenceTarget(proof backingchange.DirectPredecessorAbsence) backingfence.AbsenceTarget {
	target := backingfence.AbsenceTarget{
		ProjectID:       proof.ProjectID,
		EnvironmentID:   proof.EnvironmentID,
		ServiceID:       proof.ServiceID,
		ConsumerNetwork: backingfence.AbsenceNetwork{ID: proof.ConsumerNetworkID, DockerID: proof.ConsumerDockerID},
	}
	if proof.PriorRuntime != nil {
		target.PriorContainerID = proof.PriorRuntime.ContainerID
	}
	if proof.RetainedVolume != nil {
		target.RetainedVolumes = []backingfence.AbsenceVolume{
			{ID: proof.RetainedVolume.ID, Key: proof.RetainedVolume.Key},
		}
	}
	return target
}

func (cut preparedPostgresInstanceFence) fence(ctx context.Context, engine postgresInstanceFenceEngine,
	record func(context.Context, PostgresInstanceFenceMutation) error,
	inspect func(context.Context, backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error),
) (PostgresInstanceFenceObservation, error) {
	ctx, cancel := context.WithDeadline(ctx, cut.binding.Attempt.Deadline)
	defer cancel()
	result := PostgresInstanceFenceObservation{Binding: cut.binding}
	if cut.absence != nil {
		if cut.dormant == nil {
			return PostgresInstanceFenceObservation{}, invalidPostgresInstanceFence()
		}
		observed, err := engine.ProveDirectAbsence(ctx, *cut.absence, *cut.dormant)
		if err != nil {
			return PostgresInstanceFenceObservation{}, err
		}
		result.Absence = &observed
	} else {
		storage, err := inspect(ctx, *cut.target)
		if err != nil {
			return PostgresInstanceFenceObservation{}, err
		}
		if !storage.Valid() || (cut.expectedStorage.Valid() && storage != cut.expectedStorage) {
			return PostgresInstanceFenceObservation{}, invalidPostgresInstanceFence()
		}
		recheck := func(ctx context.Context) error {
			current, err := inspect(ctx, *cut.target)
			if err != nil {
				return err
			}
			if current != storage {
				return invalidPostgresInstanceFence()
			}
			return nil
		}
		observed, err := engine.Fence(ctx, *cut.target, func(ctx context.Context, action backingfence.Action, target backingfence.Target) error {
			if target != *cut.target || (action != backingfence.DisableRestart && action != backingfence.RequestShutdown) {
				return invalidPostgresInstanceFence()
			}
			if err := recheck(ctx); err != nil {
				return err
			}
			if err := record(ctx, PostgresInstanceFenceMutation{Binding: cut.binding, Action: action, Target: target, Storage: storage}); err != nil {
				return err
			}
			return recheck(ctx)
		})
		if err != nil {
			return PostgresInstanceFenceObservation{}, err
		}
		if err := recheck(ctx); err != nil {
			return PostgresInstanceFenceObservation{}, err
		}
		result.Original = &observed
		result.Storage = storage
	}
	result.ObservedAt = time.Now().UTC()
	if err := ctx.Err(); err != nil {
		return PostgresInstanceFenceObservation{}, err
	}
	if err := cut.validateObservation(result); err != nil {
		return PostgresInstanceFenceObservation{}, err
	}
	return result, nil
}

func (cut preparedPostgresInstanceFence) validateObservation(result PostgresInstanceFenceObservation) error {
	if result.ObservedAt.Before(*cut.binding.Attempt.StartedAt) ||
		!result.ObservedAt.Before(cut.binding.Attempt.Deadline) {
		return invalidPostgresInstanceFence()
	}
	if cut.absence != nil {
		observed := result.Absence
		if observed == nil || result.Original != nil || observed.ProjectID != cut.absence.ProjectID ||
			observed.EnvironmentID != cut.absence.EnvironmentID || observed.ServiceID != cut.absence.ServiceID ||
			observed.ConsumerNetworkID != cut.absence.ConsumerNetwork.ID || observed.PriorContainerID != cut.absence.PriorContainerID ||
			observed.ConsumerDockerID != "" && observed.ConsumerDockerID != cut.absence.ConsumerNetwork.DockerID ||
			observed.PrivateDockerID != "" || observed.IsolatedCandidateID != "" || observed.InactiveProxyID != "" ||
			observed.InactiveProxyEpoch != 0 || cut.dormant == nil || observed.DormantCandidateID != cut.dormant.ContainerID ||
			!slices.Contains(observed.ObservedVolumeIDs, cut.dormant.Volume.ID) {
			return invalidPostgresInstanceFence()
		}
		return nil
	}
	observed := result.Original
	if observed == nil || result.Absence != nil || observed.ContainerID != cut.target.ContainerID ||
		!observed.StartedAt.Equal(cut.target.StartedAt) || observed.Status != backingfence.Exited ||
		!observed.Fenced() || observed.ExitCode != 0 || observed.FinishedAt.After(result.ObservedAt) || !result.Storage.Valid() {
		return invalidPostgresInstanceFence()
	}
	return nil
}

func invalidPostgresInstanceFence() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL predecessor fence differs from its approved runtime or pending grant",
	)
}
