package backingfence

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type MySQLVerifyServingInput struct {
	Endpoint       MySQLDirectEndpointInput
	EndpointReport *agentpb.BackingChangeMySQLDirectEndpointReport
	EndpointAck    *agentpb.BackingChangeMySQLDirectEndpointAck
	Grant          backingchange.Effect
	GrantRevision  int64
}

type MySQLServingObservation struct {
	ServerVersion string
	ServerUUID    string
	Source        workexecution.Input
	Consumers     workexecution.Input
}

// VerifyMySQLServing confirms that the exact reviewed candidate answers
// authenticated SQL as a writable primary. The endpoint and ownership checks
// bracket the query, so a changed runtime or alias invalidates the response.
func (executor *Executor) VerifyMySQLServing(
	ctx context.Context,
	input MySQLVerifyServingInput,
	sql *mysql84execution.Executor,
	verifyConfiguration func(context.Context) error,
) (MySQLServingObservation, error) {
	if ctx == nil {
		return MySQLServingObservation{}, invalidMySQLServing()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Endpoint.Start.FinalData.Fence.Attempt.Deadline)
	defer cancel()
	proof, _, err := verifyMySQLServingReadback(
		ctx,
		input,
		sql,
		time.Now(),
		func(ctx context.Context) (MySQLDirectEndpointObservation, error) {
			return executor.ObserveMySQLDirectEndpoint(ctx, input.Endpoint, verifyConfiguration)
		},
	)
	return proof, err
}

func verifyMySQLServingReadback(ctx context.Context, input MySQLVerifyServingInput, sql *mysql84execution.Executor,
	historicalAt time.Time, observeEndpoint func(context.Context) (MySQLDirectEndpointObservation, error),
) (MySQLServingObservation, MySQLDirectEndpointObservation, error) {
	var zero MySQLServingObservation
	var noEndpoint MySQLDirectEndpointObservation
	if ctx == nil || sql == nil {
		return zero, noEndpoint, invalidMySQLServing()
	}
	plan := input.Endpoint.Start.FinalData.Fence.Plan
	endpoint, err := executionplan.DecodeMySQLDirectEndpointReport(input.EndpointReport)
	if err != nil || !proto.Equal(input.EndpointReport.GetStarted(), input.Endpoint.StartedReport) ||
		endpoint.Grant != input.Endpoint.Grant || endpoint.GrantRevision != input.Endpoint.GrantRevision ||
		endpoint.ObservedAt.After(historicalAt) || plan.RestoreArtifact == nil {
		return zero, noEndpoint, invalidMySQLServing()
	}
	committed, err := executionplan.DecodeMySQLDirectEndpointAck(input.EndpointAck, input.EndpointReport)
	if err != nil || input.GrantRevision <= input.EndpointAck.GetReceiptRevision() ||
		input.Grant.Plan != committed.Effect.Plan || input.Grant.Step != backingchange.VerifyServing ||
		input.Grant.Sequence != 6 || input.Grant.After != committed.Proof || input.Grant.Target != committed.Observed ||
		input.Grant.EndpointEpoch != 0 || input.Grant.FinalCommit != (workexecution.Input{}) ||
		input.Grant.CandidateInput != (workexecution.Input{}) {
		return zero, noEndpoint, invalidMySQLServing()
	}
	current, err := observeEndpoint(ctx)
	if err != nil {
		return zero, noEndpoint, err
	}
	if current.StableAlias != endpoint.StableAlias {
		return zero, noEndpoint, invalidMySQLServing()
	}
	runtime, err := sql.ResolveContainer(ctx)
	if err != nil {
		return zero, noEndpoint, err
	}
	candidate := current.Started.Prepared
	if runtime.ID != candidate.Candidate.ContainerID || runtime.ImageID != candidate.Candidate.LocalImageID ||
		!runtime.StartedAt.Equal(current.Started.StartedAt) || len(runtime.Mounts) != 1 ||
		runtime.Mounts[0].Name != candidate.Candidate.DataDockerName {
		return zero, noEndpoint, invalidMySQLServing()
	}
	uuid := candidate.Storage.ServerUUID
	version, err := sql.ObserveServingPrimary(ctx, runtime, uuid)
	if err != nil {
		return zero, noEndpoint, err
	}
	rechecked, err := observeEndpoint(ctx)
	if err != nil {
		return zero, noEndpoint, err
	}
	if current != rechecked {
		return zero, noEndpoint, invalidMySQLServing()
	}
	return MySQLServingObservation{ServerVersion: version, ServerUUID: uuid,
		Source: *plan.RestoreArtifact, Consumers: plan.Consumers}, rechecked, ctx.Err()
}

func invalidMySQLServing() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL serving verification requires the exact committed Direct endpoint and writable primary",
	)
}
