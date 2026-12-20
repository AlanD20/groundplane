package composehelper

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// cleanupManagedProvisionVolumes retires only named Docker objects. The data
// volume must still be a local bind volume for the captured host directory.
// The caller owns the recovery claims and must have retired the runtimes.
func cleanupManagedProvisionVolumes(ctx context.Context, commands runner.Runner, spec managedPostgresDormantSpec,
	recovery backingprovision.ManagedPostgresRecovery,
) error {
	if ctx == nil || commands == nil || spec.socket == nil || spec.socket.Validate() != nil ||
		spec.artifact == nil || spec.data == nil || spec.socket.EnvironmentID != spec.plan.EnvironmentID ||
		spec.socket.ServiceID != spec.plan.PrimaryID || spec.data.GetVolumeId() != spec.plan.DataVolumeID ||
		spec.data.GetDockerName() != "gp_vol_"+strings.ToLower(
			spec.plan.DataVolumeID,
		) || recovery.Forward.FinishedAt == nil {
		return invalidManagedPostgresProvisionCleanup()
	}
	upper := *recovery.Forward.FinishedAt
	if recovery.Forward.Deadline.Before(upper) {
		upper = recovery.Forward.Deadline
	}
	dataPath := filepath.Join(spec.artifact.AuthorizedVolumeDir, spec.data.ComposeName)
	targets := []struct {
		stage   backingprovision.ManagedPostgresStage
		name    string
		matches func(managedVolumeInspection) bool
	}{
		{
			stage: backingprovision.ManagedSocketVolume,
			name:  spec.socket.DockerName(),
			matches: func(observed managedVolumeInspection) bool {
				return observed.Driver == "local" && len(observed.Options) == 0 &&
					spec.socket.MatchesDockerLabels(observed.Labels)
			},
		},
		{
			stage: backingprovision.ManagedDataVolume,
			name:  spec.data.GetDockerName(),
			matches: func(observed managedVolumeInspection) bool {
				return managedVolumeMatches(observed, spec.data, dataPath, spec.artifact.ProjectName)
			},
		},
	}
	volumes := make([]managedProvisionCleanupVolume, 0, len(targets))
	for _, target := range targets {
		volume := managedProvisionCleanupVolume{name: target.name, until: upper, matches: target.matches}
		if receipt, exists := recovery.Boundary.Receipt(target.stage); exists {
			if receipt.Observation.Object != volume.name {
				return invalidManagedPostgresProvisionCleanup()
			}
			volume.from, volume.committed = receipt.Grant.AdmittedAt, true
			if receipt.Observation.ObservedAt.Before(volume.until) {
				volume.until = receipt.Observation.ObservedAt
			}
		} else if pending := recovery.Boundary.Pending; pending != nil && pending.Stage == target.stage {
			volume.from = pending.AdmittedAt
		}
		volumes = append(volumes, volume)
	}
	return retireManagedProvisionVolumes(ctx, commands, volumes)
}

type managedProvisionCleanupVolume struct {
	name        string
	from, until time.Time
	committed   bool
	matches     func(managedVolumeInspection) bool
}

type managedProvisionCleanupVolumeObservation struct {
	CreatedAt  string
	Mountpoint string
}

func retireManagedProvisionVolumes(
	ctx context.Context,
	commands runner.Runner,
	volumes []managedProvisionCleanupVolume,
) error {
	pins := make([]*managedProvisionCleanupVolumeObservation, len(volumes))
	for index, volume := range volumes {
		var err error
		pins[index], err = inspectManagedProvisionCleanupVolume(ctx, commands, volume)
		if err != nil {
			return err
		}
	}
	for index, volume := range volumes {
		if pins[index] == nil {
			continue
		}
		current, err := inspectManagedProvisionCleanupVolume(ctx, commands, volume)
		if err != nil {
			return err
		}
		if current == nil {
			continue
		}
		if *current != *pins[index] {
			return invalidManagedPostgresProvisionCleanup()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		result, removeErr := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"volume", "rm", "--", volume.name}})
		clear(result.Stdout)
		if err := requireManagedProvisionVolumeAbsent(ctx, commands, volume.name); err != nil {
			return errs.WrapJoined(errs.KindStateConflict, err, removeErr)
		}
	}
	for _, volume := range volumes {
		if err := requireManagedProvisionVolumeAbsent(ctx, commands, volume.name); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func inspectManagedProvisionCleanupVolume(ctx context.Context, commands runner.Runner,
	volume managedProvisionCleanupVolume,
) (*managedProvisionCleanupVolumeObservation, error) {
	return inspectManagedCleanupVolume(ctx, commands, volume, "")
}

func inspectManagedCleanupVolume(ctx context.Context, commands runner.Runner,
	volume managedProvisionCleanupVolume, soleHolder string,
) (*managedProvisionCleanupVolumeObservation, error) {
	present, err := managedVolumeExists(ctx, commands, volume.name)
	if err != nil || !present {
		return nil, err
	}
	if volume.from.IsZero() || volume.until.Before(volume.from) {
		return nil, invalidManagedPostgresProvisionCleanup()
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"volume", "inspect", "--format", "{{json .}}", volume.name}})
	if err != nil {
		return nil, postgresRestoreCommandError(err, "could not inspect the captured Managed PostgreSQL Volume")
	}
	defer clear(result.Stdout)
	var actual struct {
		managedVolumeInspection
		managedProvisionCleanupVolumeObservation
		Scope string
	}
	if json.Unmarshal(result.Stdout, &actual) != nil || actual.Name != volume.name || actual.Scope != "local" ||
		!filepath.IsAbs(actual.Mountpoint) || filepath.Clean(actual.Mountpoint) != actual.Mountpoint ||
		actual.Mountpoint == actual.Options["device"] ||
		!volume.matches(
			actual.managedVolumeInspection,
		) || !managedProvisionVolumeCreatedWithin(actual.CreatedAt, volume) {
		return nil, invalidManagedPostgresProvisionCleanup()
	}
	// All Docker container states retain their named volume references,
	// including stopped containers. Non-force removal also keeps Docker's
	// own reference check in force after this readback.
	references, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc", "--filter", "volume=" + volume.name}})
	if err != nil {
		return nil, postgresRestoreCommandError(err, "could not inspect Managed PostgreSQL Volume references")
	}
	defer clear(references.Stdout)
	if strings.TrimSpace(string(references.Stdout)) != soleHolder {
		return nil, errs.New(errs.KindResourceInUse, "a container retains the captured Managed PostgreSQL Volume")
	}
	return &actual.managedProvisionCleanupVolumeObservation, nil
}

func managedProvisionVolumeCreatedWithin(value string, volume managedProvisionCleanupVolume) bool {
	if value == "" {
		return volume.committed
	}
	created, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return false
	}
	lower := volume.from
	// Docker versions that emit whole seconds discard the subsecond part of
	// the creation time. Accept the first second only when it overlaps the
	// grant. Keep exact comparisons when Docker reports fractional seconds.
	if !strings.Contains(value, ".") {
		lower = lower.Truncate(time.Second)
	}
	return !created.Before(lower) && !created.After(volume.until)
}

func requireManagedProvisionVolumeAbsent(ctx context.Context, commands runner.Runner, name string) error {
	present, err := managedVolumeExists(ctx, commands, name)
	if err != nil {
		return err
	}
	if present {
		return invalidManagedPostgresProvisionCleanup()
	}
	return nil
}
