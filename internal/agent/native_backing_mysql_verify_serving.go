package agent

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (exchange *nativeExchange) verifyDirectMySQLServing(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	endpoint mysqlDirectEndpointReadback,
	volumeRoot string,
) (_ backingchange.Receipt, resultErr error) {
	var zero backingchange.Receipt
	if ctx == nil || exchange == nil || started.StartedAt == nil || started.Executor != exchange.identity {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if !workexecution.SameAssignment(bound.Attempt, started) || bound.Plan.Mode != backingchange.Direct ||
		bound.Runtime.GetMysqlRestoreTool() == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	committed, err := executionplan.DecodeMySQLDirectEndpointAck(endpoint.Ack, endpoint.Report)
	if err != nil || committed != endpoint.Receipt || committed.Effect.Plan != started.Input ||
		len(bound.Cutover.Receipts) >= 5 && bound.Cutover.Receipts[4] != committed {
		return zero, invalidDirectMySQLCandidate()
	}
	grant := backingchange.Effect{Plan: started.Input, Sequence: 6, Step: backingchange.VerifyServing,
		After: committed.Proof, Target: committed.Observed}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, grant)
	if err != nil {
		return zero, err
	}
	if revision <= endpoint.Ack.GetReceiptRevision() ||
		bound.Cutover.Pending != nil && bound.Cutover.Pending.Sequence == 6 &&
			(!replay || revision != bound.PendingGrantRevision || *bound.Cutover.Pending != grant) {
		return zero, invalidDirectMySQLCandidate()
	}
	fence, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	sql, err := newDirectMySQLServingSQL(bound)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindStorageUnavailable, err, fence.Close())
	}
	defer func() {
		sqlErr, fenceErr := sql.Close(), fence.Close()
		if sqlErr != nil || fenceErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, sqlErr, fenceErr)
		}
	}()
	verifyConfiguration := func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	}
	proof, err := fence.VerifyMySQLServing(ctx, backingfence.MySQLVerifyServingInput{
		Endpoint: endpoint.Input, EndpointReport: endpoint.Report, EndpointAck: endpoint.Ack,
		Grant: grant, GrantRevision: revision,
	}, sql, verifyConfiguration)
	if err != nil {
		return zero, err
	}
	report, err := executionplan.EncodeMySQLServingReport(started, executionplan.MySQLServingWireObservation{
		Grant: grant, GrantRevision: revision, ObservedAt: time.Now().UTC(), ServerVersion: proof.ServerVersion,
		ServerUUID: proof.ServerUUID, Source: proof.Source, Consumers: proof.Consumers,
	})
	if err != nil {
		return zero, err
	}
	accessRevision, err := exchange.verifyMySQLServingAccess(ctx, endpoint, report,
		func(ctx context.Context) (backingfence.MySQLDirectEndpointObservation, error) {
			return fence.ObserveMySQLDirectEndpoint(ctx, endpoint.Input, verifyConfiguration)
		})
	if err != nil {
		return zero, err
	}
	report.AccessProofRevision = accessRevision
	report.ObservedAt = timestamppb.New(time.Now().UTC())
	return exchange.reportMySQLServing(ctx, report)
}

func (exchange *nativeExchange) reportMySQLServing(
	ctx context.Context,
	report *agentpb.BackingChangeMySQLServingReport,
) (
	backingchange.Receipt, error,
) {
	route, err := executionplan.MySQLServingReportRoute(report)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlServingReport{
			BackingChangeMysqlServingReport: report,
		}},
		report.GetGrant().GetAttempt(),
		executionplan.MySQLServingExchangeKind,
		route,
	)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	return executionplan.DecodeMySQLServingAck(response.GetBackingChangeMysqlServingAck(), report)
}

func newDirectMySQLServingSQL(bound executionplan.BoundBackingChange) (*mysql84execution.Executor, error) {
	compose := bound.Runtime.GetCompose()
	if len(compose.GetServices()) != 1 {
		return nil, invalidDirectMySQLCandidate()
	}
	service := compose.GetServices()[0]
	var data *agentpb.ComposeVolume
	for _, volume := range compose.GetVolumes() {
		if volume.GetVolumeId() == bound.Plan.CandidateVolume {
			if data != nil {
				return nil, invalidDirectMySQLCandidate()
			}
			data = volume
		}
	}
	if data == nil {
		return nil, invalidDirectMySQLCandidate()
	}
	containerLabels, err := mysqlServingComposeLabels(
		service.GetExpectedLabels(),
		compose.GetProjectName(),
		"service",
		service.GetComposeName(),
	)
	if err != nil {
		return nil, err
	}
	volumeLabels, err := mysqlServingComposeLabels(
		data.GetExpectedLabels(),
		compose.GetProjectName(),
		"volume",
		data.GetComposeName(),
	)
	if err != nil {
		return nil, err
	}
	return mysql84execution.New(mysql84execution.Selection{
		ImageReference: bound.Runtime.GetImageReference(),
		ImageID:        "sha256:" + hex.EncodeToString(bound.Runtime.GetLocalImageIdSha256()),
		ImageOS:        service.GetImageOs(), Architecture: service.GetImageArchitecture(), Variant: service.GetImageVariant(),
		Labels: containerLabels, VolumeName: data.GetDockerName(), VolumeLabels: volumeLabels,
	}, nil)
}

func mysqlServingComposeLabels(pairs []*agentpb.LabelPair, project, kind, name string) (map[string]string, error) {
	if project == "" || name == "" || len(pairs) == 0 {
		return nil, invalidDirectMySQLCandidate()
	}
	labels := map[string]string{"com.docker.compose.project": project, "com.docker.compose." + kind: name}
	for _, pair := range pairs {
		if existing, seen := labels[pair.GetKey()]; pair.GetKey() == "" || seen && existing != pair.GetValue() {
			return nil, invalidDirectMySQLCandidate()
		}
		labels[pair.GetKey()] = pair.GetValue()
	}
	return labels, nil
}
