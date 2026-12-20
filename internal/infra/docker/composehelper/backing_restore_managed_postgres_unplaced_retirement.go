package composehelper

import (
	"context"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type ManagedPostgresPreverificationInput struct {
	Forward             workexecution.Attempt
	Replacement         workexecution.Identity
	Plan                backingchange.Plan
	Authority           backingchange.ManagedEndpointAuthority
	AuthorityInput      workexecution.Input
	RuntimeInput        []byte
	VolumeRoot          string
	Adopted             pginstancebackup.RestoreCandidateTransfer
	PriorRuntime        []byte
	PriorAbsence        []byte
	PlacementRevision   int64
	PlacementAdmittedAt time.Time
	Dormant             *executionplan.DormantBackingCandidate
}

// CheckManagedPostgresPreverificationStorage confirms exact presence or absence
// of the adopted inode. Any candidate Docker objects require an admitted
// placement, exact lineage and no foreign references.
func CheckManagedPostgresPreverificationStorage(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
) (bool, error) {
	if input.PlacementRevision != 0 {
		return checkManagedPostgresPreverificationPlacement(ctx, commands, input)
	}
	inspect, _, _, err := openManagedPostgresPreverificationStorage(ctx, commands, input)
	if err != nil {
		return false, err
	}
	return inspect(ctx)
}

// RetireManagedPostgresPreverificationStorage removes the exact placement
// objects and adopted directory. Its caller holds the local Work and stage claims
// and validates durable retirement custody, private staging and the original.
func RetireManagedPostgresPreverificationStorage(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
	verify func(context.Context) error,
) error {
	if verify == nil {
		return invalidManagedPostgresDormantCleanup()
	}
	if input.PlacementRevision != 0 {
		if err := retireManagedPostgresPreverificationPlacement(ctx, commands, input, verify); err != nil {
			return err
		}
		verifySource := verify
		verify = func(ctx context.Context) error {
			if err := verifySource(ctx); err != nil {
				return err
			}
			_, err := checkManagedPostgresPreverificationPlacement(ctx, commands, input)
			return err
		}
	}
	inspect, path, identity, err := openManagedPostgresPreverificationStorage(ctx, commands, input)
	if err != nil {
		return err
	}
	files := environmentdirectoryhelper.Creator{}
	for {
		if err := verify(ctx); err != nil {
			return err
		}
		present, err := inspect(ctx)
		if err != nil {
			return err
		}
		if !present {
			return ctx.Err()
		}
		batch, err := files.RemoveAdoptedManagedVolume(ctx, path, identity)
		if err != nil {
			return err
		}
		if batch.Complete {
			if err := verify(ctx); err != nil {
				return err
			}
			remains, err := inspect(ctx)
			if err != nil {
				return err
			}
			if remains {
				return invalidManagedPostgresDormantCleanup()
			}
			return ctx.Err()
		}
		path.Cursor = slices.Clone(batch.NextCursor)
	}
}

func openManagedPostgresPreverificationStorage(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
) (func(context.Context) (bool, error), environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest, environmentdirectoryhelper.AdoptedManagedVolumeIdentity, error) {
	var zeroPath environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest
	var zeroIdentity environmentdirectoryhelper.AdoptedManagedVolumeIdentity
	old, current, plan := input.Forward, input.Replacement, input.Plan
	if ctx == nil || commands == nil || ctx.Err() != nil ||
		old.Validate() != nil || old.Executor.Executor != workexecution.Agent || old.Direction != workexecution.Forward ||
		old.StartedAt == nil || old.FinishedAt != nil || current.Validate() != nil || current.Executor != workexecution.Agent ||
		old.Executor.HostID != current.HostID || old.Executor.Generation >= current.Generation ||
		plan.Mode != backingchange.Managed || plan.Operation != backingchange.RestoreInstance || input.Authority.Plan != old.Input ||
		input.Authority.HostID != old.Executor.HostID || input.PlacementRevision < 0 ||
		(input.PlacementRevision == 0) != input.PlacementAdmittedAt.IsZero() ||
		input.Dormant != nil && (input.PlacementRevision == 0 || plan.PriorAbsence == nil) {
		return nil, zeroPath, zeroIdentity, invalidManagedPostgresDormantCleanup()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return nil, zeroPath, zeroIdentity, invalidManagedPostgresDormantCleanup()
	}
	spec, err := managedPostgresPreverificationSpec(input)
	if err != nil {
		return nil, zeroPath, zeroIdentity, err
	}
	at, err := ids.Timestamp(ids.KindAttempt, old.ID)
	if err != nil {
		return nil, zeroPath, zeroIdentity, err
	}
	intent, err := hex.DecodeString(old.Input.SHA256)
	if err != nil {
		return nil, zeroPath, zeroIdentity, err
	}
	path := environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{TaskID: old.TaskID,
		OperationID:  ids.DeriveAt(ids.KindOperation, at, old.ID, "retire-managed-postgres-unplaced"),
		IntentSHA256: intent, VolumeRoot: input.VolumeRoot, VolumeDir: spec.artifact.AuthorizedVolumeDir,
		VolumeID: input.Adopted.VolumeID, ComposeKey: spec.data.GetComposeName()}
	identity := environmentdirectoryhelper.AdoptedManagedVolumeIdentity{Device: input.Adopted.DataDevice,
		Inode: input.Adopted.DataInode, PriorComposeKey: input.Authority.OriginalVolumeKey}
	observer, err := localPostgresRollbackObserver(current.AgentID, input.VolumeRoot)
	if err != nil {
		return nil, zeroPath, zeroIdentity, err
	}
	local := postgresRollbackAgentRunner{Runner: commands}
	return func(ctx context.Context) (bool, error) {
		state, err := postgresDormantRetirementDockerState(ctx, local, spec, "", observer)
		if err != nil {
			return false, err
		}
		if state.Container || state.Volume {
			return false, invalidManagedPostgresDormantCleanup()
		}
		return (environmentdirectoryhelper.Creator{}).InspectAdoptedManagedVolume(ctx, path, identity)
	}, path, identity, nil
}

func managedPostgresPreverificationSpec(input ManagedPostgresPreverificationInput) (dormantPostgresSpec, error) {
	runtime, err := executionplan.OpenManagedPostgresPreparation(input.Plan, input.Authority, input.AuthorityInput,
		input.Forward.Executor.HostID, input.RuntimeInput)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	network, err := networkname.New(input.Authority.UpstreamNetwork.ID)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	return openDormantPostgresRuntimeSpec(DormantPostgresRestoreInput{
		Plan: input.Plan, RuntimeInput: input.RuntimeInput, VolumeRoot: input.VolumeRoot, Adopted: input.Adopted,
	}, runtime, network)
}
