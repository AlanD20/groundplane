package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRollbackOriginalReadback struct {
	PostgresRollbackFencedPair
	FenceRevision          int64
	FenceProof             workexecution.Input
	OriginalImageID        string
	OriginalArtifactSHA256 string
	Route                  backingendpoint.ManagedObservation
	ConfigSHA256           string
	ObservedAt             time.Time
}

// VerifyManagedPostgresRollbackOriginal reopens the exact committed fence and
// verifies the retained image and mounts while both databases remain stopped.
// The caller authenticates the assignment and holds the local lifecycle claim.
func VerifyManagedPostgresRollbackOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	originalApplied []byte,
) (ManagedPostgresRollbackOriginalReadback, error) {
	var zero ManagedPostgresRollbackOriginalReadback
	if ctx == nil || commands == nil || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	saved, attempt := input.Assignment, input.Attempt
	if saved.Fenced == nil || saved.FenceRevision != saved.CheckpointRevision ||
		saved.FenceRevision <= saved.Fenced.GrantRevision ||
		attempt.StartedAt == nil ||
		!time.Now().Before(attempt.Deadline) {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	return readManagedPostgresRollbackOriginalHost(ctx, commands, input, originalApplied, attempt.Deadline)
}

func readManagedPostgresRollbackOriginalHost(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	originalApplied []byte,
	until time.Time,
) (_ ManagedPostgresRollbackOriginalReadback, resultErr error) {
	var zero ManagedPostgresRollbackOriginalReadback
	saved, attempt := input.Assignment, input.Attempt
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		return zero, err
	}
	clear(wire.GetManagedPostgresRollback())
	spec, err := openManagedPostgresRollbackOriginalArtifact(input, originalApplied)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	local := postgresRollbackAgentRunner{Runner: commands}
	return verifyManagedPostgresRollbackOriginalWithin(ctx, input, until, managedPostgresRollbackOriginalReads{
		pair: func(ctx context.Context) (PostgresRollbackFencedPair, error) {
			return inspectManagedPostgresRollbackFencePair(ctx, engine, input)
		},
		route: func(ctx context.Context) (backingendpoint.ManagedObservation, error) {
			if err := verifyManagedPostgresStartBridge(ctx, local, spec.network, saved.Current, nil); err != nil {
				return backingendpoint.ManagedObservation{}, err
			}
			return proxy.Inspect(ctx, managedPostgresRollbackFenceProxy(saved), saved.Authority.Reverse)
		},
		artifact: func(ctx context.Context) error {
			return inspectManagedPostgresRollbackOriginalArtifact(ctx, local, saved, spec)
		},
	})
}

type managedPostgresRollbackOriginalReads struct {
	pair     func(context.Context) (PostgresRollbackFencedPair, error)
	route    func(context.Context) (backingendpoint.ManagedObservation, error)
	artifact func(context.Context) error
}

func verifyManagedPostgresRollbackOriginalWithin(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	until time.Time, read managedPostgresRollbackOriginalReads,
) (ManagedPostgresRollbackOriginalReadback, error) {
	var zero ManagedPostgresRollbackOriginalReadback
	saved, checkpoint := input.Assignment, input.Assignment.Fenced
	expected := PostgresRollbackFencedPair{
		Original:      managedPostgresRollbackFenceObservation(checkpoint.Original),
		OriginalData:  checkpoint.Original.Storage,
		Candidate:     managedPostgresRollbackFenceObservation(checkpoint.Candidate),
		CandidateData: checkpoint.Candidate.Storage,
	}
	inspect := func() (backingendpoint.ManagedObservation, error) {
		var zero backingendpoint.ManagedObservation
		found, err := read.pair(ctx)
		if err != nil {
			return zero, err
		}
		if !samePostgresRollbackFencedPair(expected, found) {
			return zero, invalidManagedPostgresRollbackOriginal()
		}
		route, err := read.route(ctx)
		if err != nil {
			return zero, err
		}
		if route != checkpoint.Route || !route.Converged(saved.Current.Route.Generation) {
			return zero, invalidManagedPostgresRollbackOriginal()
		}
		return route, nil
	}
	if _, err := inspect(); err != nil {
		return zero, err
	}
	if err := read.artifact(ctx); err != nil {
		return zero, err
	}
	route, err := inspect()
	if err != nil {
		return zero, err
	}
	observed := time.Now().UTC()
	if ctx.Err() != nil || observed.Before(checkpoint.ObservedAt) || !observed.Before(until) {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	return ManagedPostgresRollbackOriginalReadback{
		PostgresRollbackFencedPair: expected,
		FenceRevision:              saved.FenceRevision,
		FenceProof:                 saved.FenceProof,
		OriginalImageID:            saved.Original.Primary.ImageID,
		OriginalArtifactSHA256:     saved.Original.PrimaryArtifactSHA256,
		Route:                      route,
		ConfigSHA256:               saved.Current.ConfigSHA256,
		ObservedAt:                 observed,
	}, nil
}

func openManagedPostgresRollbackOriginalArtifact(
	input ManagedPostgresRollbackFenceInput,
	raw []byte,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	topology := input.Assignment.Original
	socket, err := openManagedPostgresRecoveryOriginalSocket(topology, raw)
	if err != nil {
		return zero, err
	}
	target := topology.Primary
	artifact, err := executionplan.OpenNativePredecessorArtifact(target.EnvironmentID, raw)
	if err != nil {
		return zero, err
	}
	directory, err := environmentpath.Derive(
		input.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if err != nil || artifact.AuthorizedVolumeDir != directory {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	network, err := networkname.New(topology.UpstreamNetwork.ID)
	if err != nil {
		return zero, err
	}
	spec := dormantPostgresSpec{artifact: artifact, socket: socket, network: network, image: target.ImageID}
	for _, service := range artifact.GetServices() {
		if service.GetServiceId() == target.ServiceID && service.GetComposeName() == target.ComposeName &&
			service.GetExpectedReplicas() == 1 && service.GetImageReference() == target.ImageID {
			if spec.service != nil {
				return zero, invalidManagedPostgresRollbackOriginal()
			}
			spec.service = service
		}
	}
	for _, volume := range artifact.GetVolumes() {
		if volume.GetComposeName() == target.DataVolumeKey && volume.GetVolumeId() == target.DataVolumeID &&
			volume.GetDockerName() == "gp_vol_"+strings.ToLower(target.DataVolumeID) {
			if spec.data != nil {
				return zero, invalidManagedPostgresRollbackOriginal()
			}
			spec.data = volume
		}
	}
	if spec.service == nil || spec.data == nil {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	if len(artifact.GetVolumes()) > 1 {
		spec.additionalVolumes, err = retainedPostgresAdditionalVolumes(artifact, spec.service, target.DataVolumeID)
		if err != nil {
			return zero, err
		}
	}
	spec.tools, err = postgres16protocol.ToolsDirectory(spec.service.GetPostgresToolsImage())
	if err != nil || !dormantPostgresMountsSealed(spec) {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	return spec, nil
}

func inspectManagedPostgresRollbackOriginalArtifact(
	ctx context.Context,
	commands runner.Runner,
	saved executionplan.ManagedPostgresRollbackAssignment,
	spec dormantPostgresSpec,
) error {
	topology := saved.Original
	target := topology.Primary
	if err := verifyDormantDatabaseImage(ctx, commands, target.ImageID, target.ImageID); err != nil {
		return err
	}
	hash, err := dormantPostgresConfigHash(ctx, commands, spec)
	if err != nil {
		return err
	}
	actual, err := readManagedPostgresStartedContainer(ctx, commands, target.ContainerID)
	if err != nil {
		return err
	}
	host := managedPostgresRecoveryOriginalHost{topology: topology, spec: spec}
	_, ok := host.selectedPrivateEndpoint(actual, false)
	if saved.ForwardPlan.Operation == backingchange.ChangeRuntime {
		_, err = managedRollbackAttachment(actual, saved)
		ok = err == nil
	}
	if !ok ||
		!matchesPostgresRestoreContainer(actual.dormantPostgresContainer, spec, target.ContainerID, hash) {
		return invalidManagedPostgresRollbackOriginal()
	}
	if err := verifyPostgresRestoreAttachments(ctx, commands, spec, target.ContainerID); err != nil {
		return err
	}
	return ensurePostgresSocketVolume(ctx, commands, spec.socket, false)
}

func invalidManagedPostgresRollbackOriginal() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback requires its exact retained Compose artifact, both stopped databases and unchanged proxy route",
	)
}
