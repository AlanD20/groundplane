package composehelper

import (
	"context"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionPreflightInput struct {
	Actor                         workexecution.Identity
	VolumeRoot                    string
	PriorReference                workexecution.Input
	PriorRuntime, AppliedArtifact []byte
	ConsumerSubnet                netip.Prefix
}

type ManagedPostgresAdoptionPreflight = executionplan.ManagedPostgresAdoptionPreflight

// ObserveManagedPostgresAdoptionPreflight opens an approved Direct runtime and
// checks that its writable primary still owns the stable consumer endpoint.
// The physical evidence has no authority to alter containers or a bridge.
func ObserveManagedPostgresAdoptionPreflight(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionPreflightInput,
) (result ManagedPostgresAdoptionPreflight, resultErr error) {
	if ctx == nil || commands == nil || input.Actor.Validate() != nil || input.Actor.Executor != workexecution.Agent ||
		!executionplan.ValidManagedPostgresAdoptionSubnet(input.ConsumerSubnet) {
		return result, invalidManagedPostgresAdoptionPreflight()
	}
	approved, err := executionplan.OpenPostgresRecoveryCatalogTarget(
		input.PriorRuntime,
		input.PriorReference,
		input.VolumeRoot,
	)
	if err != nil {
		return result, err
	}
	prior := approved.Predecessor
	if prior.HostID != input.Actor.HostID {
		return result, invalidManagedPostgresAdoptionPreflight()
	}
	artifact, err := openPostgresRecoveryCatalogArtifact(PostgresRecoveryCatalogInput{
		VolumeRoot: input.VolumeRoot, PostgresRecoveryCatalogTarget: approved, AppliedArtifact: input.AppliedArtifact,
	})
	if err != nil {
		return result, err
	}
	defer clear(artifact.CanonicalYaml)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			result = ManagedPostgresAdoptionPreflight{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	target := prior.Target
	local := postgresRollbackAgentRunner{Runner: commands}
	snapshot := func(ctx context.Context) (postgresAdoptionSnapshot, error) {
		var zero postgresAdoptionSnapshot
		if _, err := readPostgresRollbackOriginalImage(ctx, local, target, artifact); err != nil {
			return zero, err
		}
		if err := inspectPostgresRecoveryCatalogSocket(ctx, local, target, artifact); err != nil {
			return zero, err
		}
		observed, err := executor.Inspect(ctx, target)
		if err != nil {
			return zero, err
		}
		if observed.Status != backingfence.Running || observed.ContainerID != target.ContainerID ||
			!observed.StartedAt.Equal(target.StartedAt) ||
			observed.RestartDisabled && target.RestartPolicy.Name != "" && target.RestartPolicy.Name != "no" {
			return zero, invalidManagedPostgresAdoptionPreflight()
		}
		storage, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, target)
		if err != nil {
			return zero, err
		}
		endpoint, err := inspectManagedPostgresAdoptionEndpoint(ctx, local, prior, input.ConsumerSubnet)
		if err != nil {
			return zero, err
		}
		return postgresAdoptionSnapshot{storage, endpoint}, nil
	}
	probe := func(ctx context.Context, address netip.Addr) (postgres16protocol.RecoveryCatalogPrimary, error) {
		current, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalogPrimary](
			func(query string) ([]byte, error) {
				return runPostgresRecoveryCatalogQuery(ctx, local, target.ContainerID, query)
			},
			postgresRecoveryCatalogPrimarySQL,
		)
		if err != nil {
			return current, err
		}
		answer, err := runEntryCommand(ctx, local, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
			Args: []string{"container", "exec", "--user=70:70", target.ContainerID, "/usr/local/bin/pg_isready",
				"--host=" + address.String(), "--port=5432", "--username=postgres", "--dbname=postgres", "--timeout=2", "--quiet"}})
		clear(answer.Stdout)
		return current, err
	}
	return verifyManagedPostgresAdoptionPreflight(ctx, input, prior, snapshot, probe, time.Now)
}

type postgresAdoptionSnapshot struct {
	Storage  PostgresDataIdentity
	Endpoint postgresAdoptionEndpoint
}

func verifyManagedPostgresAdoptionPreflight(ctx context.Context, input ManagedPostgresAdoptionPreflightInput,
	prior backingchange.DirectPredecessor, inspect func(context.Context) (postgresAdoptionSnapshot, error),
	probe func(context.Context, netip.Addr) (postgres16protocol.RecoveryCatalogPrimary, error), now func() time.Time,
) (ManagedPostgresAdoptionPreflight, error) {
	var zero ManagedPostgresAdoptionPreflight
	before, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	if before.Storage.Device == 0 || before.Storage.Inode == 0 || !before.Endpoint.IP.IsValid() {
		return zero, invalidManagedPostgresAdoptionPreflight()
	}
	primary, err := probe(ctx, before.Endpoint.IP)
	if err != nil {
		return zero, err
	}
	if primary.Validate() != nil || primary.PostmasterStartedAt.Before(prior.Target.StartedAt.Add(-2*time.Second)) ||
		primary.PostmasterStartedAt.After(now()) {
		return zero, invalidManagedPostgresAdoptionPreflight()
	}
	confirmed, err := probe(ctx, before.Endpoint.IP)
	if err != nil {
		return zero, err
	}
	if confirmed != primary {
		return zero, invalidManagedPostgresAdoptionPreflight()
	}
	after, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	if before != after || ctx.Err() != nil {
		return zero, invalidManagedPostgresAdoptionPreflight()
	}
	return ManagedPostgresAdoptionPreflight{
		PriorReference: input.PriorReference, Actor: input.Actor, ContainerID: prior.Target.ContainerID,
		ImageID: prior.Target.ImageID, StartedAt: prior.Target.StartedAt,
		VolumeID: prior.Target.DataVolumeID, VolumeKey: prior.Target.DataVolumeKey,
		Storage: backingchange.PostgresStorageIdentity(after.Storage), ConsumerNetworkID: prior.ConsumerNetworkID,
		ConsumerDockerID: after.Endpoint.DockerID, ConsumerEndpointID: after.Endpoint.EndpointID, ConsumerIP: after.Endpoint.IP,
		ConsumerSubnet: input.ConsumerSubnet, StableAlias: backingendpoint.New(prior.Target.ServiceID), Primary: primary, ObservedAt: now().UTC(),
	}, nil
}

func invalidManagedPostgresAdoptionPreflight() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption preflight requires the unchanged Direct primary, owned storage and unique consumer endpoint",
	)
}
