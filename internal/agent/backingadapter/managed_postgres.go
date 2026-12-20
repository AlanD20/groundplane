package backingadapter

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (runtime *Runtime) CapturedProcedureContainer(
	ctx context.Context,
	procedure *agentpb.AdapterProcedure,
	hostID string,
) (string, error) {
	if err := adapterprocedure.Validate(procedure); err != nil {
		return "", err
	}
	primary := procedure.GetManagedPrimary()
	if primary == nil {
		return runtime.BackingContainer(ctx, procedure.BackingServiceId)
	}
	if err := runtime.verifyManagedPostgresPrimary(ctx, primary, primary.ContainerId, hostID); err != nil {
		return "", err
	}
	return primary.ContainerId, nil
}

func (runtime *Runtime) verifyManagedPostgresPrimary(
	ctx context.Context,
	primary *agentpb.ManagedPostgresCommandPrimary,
	containerID, hostID string,
) error {
	fail := func() error {
		return errs.New(
			errs.KindStateConflict,
			"captured Managed PostgreSQL primary changed before the credential command",
		)
	}
	if runtime == nil || runtime.runner == nil || ctx == nil || containerID != primary.ContainerId ||
		hostID != primary.HostId {
		return fail()
	}
	const format = `{"id":{{json .Id}},"image":{{json .Image}},"labels":{{json .Config.Labels}},"state":{{json .State}}}`
	result, err := runtime.runner.Run(ctx, runner.RunCmdOpts{Name: "docker",
		Args: []string{"container", "inspect", "--format", format, containerID}, CaptureLimitBytes: 32 * 1024})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || result.ExitCode != 0 || len(result.Stdout) >= 32*1024 {
		return fail()
	}
	var observed struct {
		ID, Image string
		Labels    map[string]string
		State     struct {
			Running, Paused, Restarting, Dead bool
			Pid                               int
			StartedAt                         time.Time
		}
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != containerID ||
		observed.Image != primary.ImageId ||
		!observed.State.Running ||
		observed.State.Paused ||
		observed.State.Restarting ||
		observed.State.Dead ||
		observed.State.Pid <= 0 ||
		!observed.State.StartedAt.Equal(primary.StartedAt.AsTime()) {
		return fail()
	}
	labels := observed.Labels
	if labels["com.groundplane.managed"] != "true" || labels["com.groundplane.kind"] != "service" ||
		labels["com.groundplane.service-id"] != primary.ServiceId || labels["com.groundplane.project-id"] != primary.ProjectId ||
		labels["com.groundplane.environment-id"] != primary.EnvironmentId || labels["com.groundplane.plan-id"] != primary.PlanId ||
		labels["com.groundplane.render-generation"] != strconv.FormatUint(primary.RenderGeneration, 10) ||
		labels["com.docker.compose.service"] != "gp-db-instance-"+strings.ToLower(primary.ServiceId) {
		return fail()
	}
	return nil
}
