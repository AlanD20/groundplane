package composehelpercontainer

import (
	"bytes"
	"context"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/client"
)

// ExecutePostgresDormant starts a pinned local helper for the authenticated
// Agent parent. The caller holds the exclusive VerifyCandidate effect and has
// already adopted the verified inode. A recorded ID limits it to observation.
func (executor *Executor) ExecutePostgresDormant(
	ctx context.Context,
	volumeRoot string,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
	adopted pginstancebackup.RestoreCandidateTransfer,
	recordedContainerID string,
) (executionplan.DormantBackingCandidate, error) {
	return executor.executePostgresDormant(
		ctx,
		volumeRoot,
		authenticated,
		assignment,
		adopted,
		recordedContainerID,
		nil,
	)
}

// ExecuteManagedPostgresRestoreDormancy accepts one native dormant placement
// admission. The pinned helper can only create the captured candidate or read
// it back, depending on the grant. It cannot change the active route.
func (executor *Executor) ExecuteManagedPostgresRestoreDormancy(
	ctx context.Context,
	volumeRoot string,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
	adopted pginstancebackup.RestoreCandidateTransfer,
	admission backingchange.ManagedPostgresDormantAdmission,
) (executionplan.DormantBackingCandidate, error) {
	return executor.executePostgresDormant(ctx, volumeRoot, authenticated, assignment, adopted, "", &admission)
}

func (executor *Executor) executePostgresDormant(
	ctx context.Context,
	volumeRoot string,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
	adopted pginstancebackup.RestoreCandidateTransfer,
	recordedContainerID string,
	admission *backingchange.ManagedPostgresDormantAdmission,
) (executionplan.DormantBackingCandidate, error) {
	if executor == nil || executor.engine == nil || ctx == nil {
		return executionplan.DormantBackingCandidate{}, errs.New(
			errs.KindInternal,
			"postgres dormant helper container is not configured",
		)
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, authenticated)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	bounded, cancel := context.WithDeadline(ctx, bound.Attempt.Deadline)
	defer cancel()
	if err := bounded.Err(); err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	deadline, _ := bounded.Deadline()
	request := composehelper.PostgresDormantHelperRequest{
		Input: composehelper.DormantPostgresRestoreInput{Plan: bound.Plan, RuntimeInput: assignment.GetRuntimeInput(),
			VolumeRoot: volumeRoot, Adopted: adopted}, Deadline: deadline, ContainerID: recordedContainerID,
	}
	if admission != nil {
		if bound.ManagedEndpoint == nil || bound.ManagedEndpointInput != admission.AuthorityInput ||
			bound.PendingGrantRevision != 0 && bound.PendingGrantRevision != admission.GrantRevision {
			return executionplan.DormantBackingCandidate{}, errs.New(
				errs.KindStateConflict,
				"Managed PostgreSQL dormant placement differs from the native assignment",
			)
		}
		request.Managed = &composehelper.ManagedPostgresRestoreDormancy{
			Reviewed:     *bound.ManagedEndpoint,
			Admission:    *admission,
			PriorAbsence: assignment.GetPriorAbsenceInput(),
		}
	}
	framed, err := composehelper.MarshalPostgresDormantHelperRequest(request)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	defer clear(framed)
	options := executor.postgresDormantHelperOptions(bound, request)
	// An interrupted helper may have completed the create. Fence and reclaim
	// that exact owner before another helper can inspect the resulting object.
	if admission == nil {
		if err := executor.stopNamedHelper(bounded, options.Name, options.Config.Labels); err != nil {
			return executionplan.DormantBackingCandidate{}, err
		}
	}
	response, err := executor.executeFrame(bounded, options, framed)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	defer clear(response)
	return composehelper.ReadPostgresDormantHelperResponse(bounded, bytes.NewReader(response), request)
}

func (executor *Executor) postgresDormantHelperOptions(bound executionplan.BoundBackingChange,
	request composehelper.PostgresDormantHelperRequest,
) client.ContainerCreateOptions {
	options := createOptions(executor.image, composehelper.PostgresDormantHelperCommand, bound.Runtime.GetCompose())
	options.Name = "gp-postgres-dormant-" + bound.Attempt.ID
	labels := releaseHelperLabels(bound.Attempt)
	labels["io.groundplane.role"] = "postgres-dormant-executor"
	labels["io.groundplane.runtime-input-sha256"] = bound.Plan.CandidateInput.SHA256
	labels["io.groundplane.adopted-volume"] = request.Input.Adopted.VolumeID
	labels["io.groundplane.adopted-device"] = strconv.FormatUint(request.Input.Adopted.DataDevice, 10)
	labels["io.groundplane.adopted-inode"] = strconv.FormatUint(request.Input.Adopted.DataInode, 10)
	if managed := request.Managed; managed != nil {
		labels["io.groundplane.managed-dormant-admission"] = strconv.FormatInt(managed.Admission.Revision, 10)
		labels["io.groundplane.managed-endpoint-authority"] = managed.Admission.AuthorityInput.SHA256
	}
	options.Config.Labels = labels
	options.Config.Env = []string{environmentdirectoryhelper.VolumeRootEnv + "=" + request.Input.VolumeRoot}
	return options
}
