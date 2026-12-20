package composehelpercontainer

import (
	"bytes"
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/client"
)

// ExecutePostgresRestoreLifecycle runs exactly one pinned helper operation.
// The authenticated parent must use Start only on the first successful durable
// dispatch claim. A lost claim or helper acknowledgement permits Reconcile
// only. The child independently reopens the prior fence immediately before
// any start, using just the captured runtime or missing-primary census scope.
func (executor *Executor) ExecutePostgresRestoreLifecycle(
	ctx context.Context,
	volumeRoot string,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
	authority composehelper.PostgresRestoreLifecycleAuthority,
) (composehelper.PostgresRestoreLifecycleResult, error) {
	return executor.executePostgresRestoreLifecycle(ctx, volumeRoot, authenticated, assignment, authority, true)
}

// VerifyInterruptedPostgresRestoreLifecycle permits only the Verify operation.
// The replacement observer uses its own bounded inspection context, including
// after the original attempt expired. It cannot retire the prior helper. An
// occupied exact helper name fails closed without touching that container.
func (executor *Executor) VerifyInterruptedPostgresRestoreLifecycle(
	ctx context.Context,
	volumeRoot string,
	prior workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
	authority composehelper.PostgresRestoreLifecycleAuthority,
) (composehelper.PostgresRestoreLifecycleResult, error) {
	if authority.Operation != composehelper.PostgresRestoreVerify {
		return composehelper.PostgresRestoreLifecycleResult{}, errs.New(
			errs.KindStateConflict,
			"interrupted PostgreSQL lifecycle permits serving inspection only",
		)
	}
	return executor.executePostgresRestoreLifecycle(ctx, volumeRoot, prior, assignment, authority, false)
}

func (executor *Executor) executePostgresRestoreLifecycle(
	ctx context.Context,
	volumeRoot string,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
	authority composehelper.PostgresRestoreLifecycleAuthority,
	retirePriorHelper bool,
) (composehelper.PostgresRestoreLifecycleResult, error) {
	var zero composehelper.PostgresRestoreLifecycleResult
	if executor == nil || executor.engine == nil || ctx == nil {
		return zero, errs.New(errs.KindInternal, "postgres restore lifecycle helper is not configured")
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, authenticated)
	if err != nil {
		return zero, err
	}
	if retirePriorHelper {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, bound.Attempt.Deadline)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if bound.Plan.PriorRuntime != nil {
		prior := assignment.GetPriorRuntimeInput()
		if len(authority.PriorInput) != 0 && !bytes.Equal(authority.PriorInput, prior) {
			return zero, errs.New(
				errs.KindStateConflict,
				"postgres restore helper predecessor differs from its authenticated assignment",
			)
		}
		authority.PriorInput = prior
	}
	deadline, ok := ctx.Deadline()
	if !ok || !deadline.After(time.Now()) {
		return zero, errs.New(
			errs.KindStateConflict,
			"postgres restore lifecycle helper requires a live inspection window",
		)
	}
	prepared := authority.Prepared
	request := composehelper.PostgresRestoreLifecycleRequest{
		Input: composehelper.DormantPostgresRestoreInput{
			Plan:         bound.Plan,
			RuntimeInput: assignment.GetRuntimeInput(),
			VolumeRoot:   volumeRoot,
			Adopted: pginstancebackup.RestoreCandidateTransfer{
				VolumeID:     prepared.DataVolumeID,
				DockerVolume: prepared.DataDockerName,
				DataDevice:   prepared.DataDevice,
				DataInode:    prepared.DataInode,
			},
		}, Authority: authority,
		HostID: authenticated.HostID, Deadline: deadline,
	}
	framed, err := composehelper.MarshalPostgresRestoreLifecycleRequest(request)
	if err != nil {
		return zero, err
	}
	defer clear(framed)
	options := executor.postgresRestoreLifecycleOptions(bound, request)
	// An interrupted start helper has the same exact name/labels as the
	// read-only recovery helper. Reconciliation fences that owner first.
	// The launch operation never removes another helper to obtain a retry.
	if retirePriorHelper && authority.Operation != composehelper.PostgresRestoreStart {
		if err := executor.stopNamedHelper(ctx, options.Name, options.Config.Labels); err != nil {
			return zero, err
		}
	}
	response, err := executor.executeFrame(ctx, options, framed)
	if err != nil {
		return zero, err
	}
	defer clear(response)
	return composehelper.ReadPostgresRestoreLifecycleResult(ctx, bytes.NewReader(response), request)
}

func (executor *Executor) postgresRestoreLifecycleOptions(bound executionplan.BoundBackingChange,
	request composehelper.PostgresRestoreLifecycleRequest,
) client.ContainerCreateOptions {
	options := createOptions(
		executor.image,
		composehelper.PostgresRestoreLifecycleHelperCommand,
		bound.Runtime.GetCompose(),
	)
	options.Name = "gp-postgres-restore-runtime-" + bound.Attempt.ID
	labels := releaseHelperLabels(bound.Attempt)
	labels["io.groundplane.role"] = backingfence.PostgresRestoreLifecycleObserverRole
	labels["io.groundplane.candidate-container"] = request.Authority.Prepared.ContainerID
	labels["io.groundplane.start-dispatch-revision"] = strconv.FormatInt(request.Authority.DispatchRevision, 10)
	labels["io.groundplane.runtime-input-sha256"] = bound.Plan.CandidateInput.SHA256
	options.Config.Labels = labels
	options.Config.Env = []string{environmentdirectoryhelper.VolumeRootEnv + "=" + request.Input.VolumeRoot}
	return options
}
