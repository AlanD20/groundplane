package composehelpercontainer

import (
	"bytes"
	"context"
	"encoding/hex"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/client"
)

type MySQLDormantExecution struct {
	VolumeRoot    string
	Started       workexecution.Attempt
	Effect        backingchange.Effect
	GrantRevision int64
	Origin        mysqlrestorecandidate.Request
	Adopted       mysqlrestorecandidate.StorageTransferEvidence
	Recorded      *executionplan.DormantBackingCandidate
}

// ExecuteMySQLDormant starts the pinned local helper under the already
// acknowledged native effect. A recorded candidate requires read-only
// reconciliation. Before accepting either result the Agent verifies the
// exact original stopped runtime, both data trees and the recovered UUID.
func (executor *Executor) ExecuteMySQLDormant(ctx context.Context, authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment, input MySQLDormantExecution,
) (_ executionplan.DormantBackingCandidate, resultErr error) {
	var zero executionplan.DormantBackingCandidate
	if executor == nil || executor.engine == nil || ctx == nil {
		return zero, invalidMySQLDormantExecution()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, authenticated)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLDormantExecution(bound, input); err != nil {
		return zero, err
	}
	bounded, cancel := context.WithDeadline(ctx, input.Started.Deadline)
	defer cancel()
	if err := bounded.Err(); err != nil {
		return zero, err
	}
	deadline, _ := bounded.Deadline()
	request := composehelper.MySQLDormantHelperRequest{
		Input: composehelper.MySQLDormantRestoreInput{Plan: bound.Plan, RuntimeInput: assignment.GetRuntimeInput(),
			VolumeRoot: input.VolumeRoot, Origin: input.Origin, Adopted: input.Adopted},
		Deadline: deadline, Recorded: input.Recorded,
	}
	framed, err := composehelper.MarshalMySQLDormantHelperRequest(request)
	if err != nil {
		return zero, err
	}
	defer clear(framed)
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	options := executor.mySQLDormantHelperOptions(bound, request)
	if err := executor.stopNamedHelper(bounded, options.Name, options.Config.Labels); err != nil {
		return zero, err
	}
	response, err := executor.executeFrame(bounded, options, framed)
	if err != nil {
		return zero, err
	}
	defer clear(response)
	observed, err := composehelper.ReadMySQLDormantHelperResponse(bounded, bytes.NewReader(response), request)
	if err != nil {
		return zero, err
	}
	if err := storage.VerifyDormantTransferredStorage(bounded, input.Origin, input.Adopted, observed.Binding); err != nil {
		return zero, err
	}
	return observed.Candidate, nil
}

func validateMySQLDormantExecution(bound executionplan.BoundBackingChange, input MySQLDormantExecution) error {
	attempt, effect := input.Started, input.Effect
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward || !workexecution.SameAssignment(bound.Attempt, attempt) ||
		bound.Plan.Mode != backingchange.Direct || input.GrantRevision <= 0 ||
		input.Origin.TaskID != attempt.TaskID || input.Origin.AttemptID != attempt.ID ||
		input.Origin.ExpectedCatalogInventorySHA256 != hex.EncodeToString(
			bound.Artifact.GetArchive().GetCatalogInventorySha256(),
		) ||
		effect.Plan != attempt.Input || effect.Target.VolumeID != bound.Plan.CandidateVolume ||
		bound.Artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return invalidMySQLDormantExecution()
	}
	expected := bound.Cutover
	if expected.Pending == nil {
		var err error
		expected, err = expected.Begin(bound.Plan)
		if err != nil {
			return err
		}
	} else if bound.PendingGrantRevision != input.GrantRevision {
		return invalidMySQLDormantExecution()
	}
	if expected.Pending == nil || *expected.Pending != effect {
		return invalidMySQLDormantExecution()
	}
	switch effect.Step {
	case backingchange.VerifyCandidate:
		if effect.Sequence != 1 || len(bound.Cutover.Receipts) != 0 {
			return invalidMySQLDormantExecution()
		}
	case backingchange.VerifyFinalData:
		if effect.Sequence != 3 || input.Recorded == nil || len(bound.Cutover.Receipts) != 2 ||
			bound.Cutover.Receipts[1].Effect.Step != backingchange.FenceOriginal ||
			bound.Cutover.Receipts[1].Proof != effect.After {
			return invalidMySQLDormantExecution()
		}
		generation, err := input.Recorded.Generation()
		if err != nil || generation != effect.Target {
			return invalidMySQLDormantExecution()
		}
	default:
		return invalidMySQLDormantExecution()
	}
	return nil
}

func (executor *Executor) mySQLDormantHelperOptions(bound executionplan.BoundBackingChange,
	request composehelper.MySQLDormantHelperRequest,
) client.ContainerCreateOptions {
	options := createOptions(executor.image, composehelper.MySQLDormantHelperCommand, bound.Runtime.GetCompose())
	options.Name = "gp-mysql-dormant-" + bound.Attempt.ID
	adopted := request.Input.Adopted
	labels := releaseHelperLabels(bound.Attempt)
	labels["io.groundplane.role"] = "mysql-dormant-executor"
	labels["io.groundplane.runtime-input-sha256"] = bound.Plan.CandidateInput.SHA256
	labels["io.groundplane.adopted-volume"] = adopted.Intent.Target.CandidateVolumeID
	labels["io.groundplane.adopted-device"] = strconv.FormatUint(adopted.Intent.Device, 10)
	labels["io.groundplane.adopted-inode"] = strconv.FormatUint(adopted.Intent.Inode, 10)
	labels["io.groundplane.mysql-transfer-sha256"] = hex.EncodeToString(adopted.TreeSHA256[:])
	options.Config.Labels = labels
	options.Config.Env = []string{environmentdirectoryhelper.VolumeRootEnv + "=" + request.Input.VolumeRoot}
	return options
}

func invalidMySQLDormantExecution() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL dormant helper requires its exact authenticated restore attempt and native stage",
	)
}
