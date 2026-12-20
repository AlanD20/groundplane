package backingfence

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type MySQLDirectEndpointInput struct {
	Start         MySQLCandidateStartInput
	StartedReport *agentpb.BackingChangeMySQLCandidateStartedReport
	StartedAck    *agentpb.BackingChangeMySQLCandidateStartedAck
	Grant         backingchange.Effect
	GrantRevision int64
}

type MySQLDirectEndpointObservation struct {
	Started     MySQLStartedCandidate
	StableAlias string
}

// ObserveMySQLDirectEndpoint independently observes the exact committed
// candidate and its sole stable alias under a new SwitchEndpoint grant.
// Direct cutover requires no host mutation or new credentials.
func (executor *Executor) ObserveMySQLDirectEndpoint(ctx context.Context, input MySQLDirectEndpointInput,
	verifyConfiguration func(context.Context) error,
) (MySQLDirectEndpointObservation, error) {
	if ctx == nil {
		return MySQLDirectEndpointObservation{}, invalidMySQLDirectEndpoint()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Start.FinalData.Fence.Attempt.Deadline)
	defer cancel()
	return executor.observeMySQLDirectEndpointAt(ctx, input, time.Now(), verifyConfiguration)
}

func (executor *Executor) observeMySQLDirectEndpointAt(ctx context.Context, input MySQLDirectEndpointInput,
	evidenceAt time.Time, verifyConfiguration func(context.Context) error,
) (_ MySQLDirectEndpointObservation, resultErr error) {
	var zero MySQLDirectEndpointObservation
	if executor == nil || executor.docker == nil || ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLDirectEndpoint()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	scope, started, err := openMySQLDirectEndpoint(input, evidenceAt)
	if err != nil {
		return zero, err
	}
	final := input.Start.FinalData
	census, prior, err := executor.openMySQLFinalDataCensusAt(ctx, final.Fence, scope.fence, started.StartedAt)
	if err != nil {
		return zero, err
	}
	if census.target.ConsumerNetwork.DockerID != started.Intent.Candidate.ConsumerDockerID {
		return zero, invalidMySQLDirectEndpoint()
	}
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	verify := func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		return storage.VerifyServingTransferIdentity(ctx, final.Fence.Origin, final.Fence.Adopted)
	}
	observed, err := executor.readMySQLStartedCandidate(
		ctx,
		final,
		scope.fence,
		census,
		prior,
		mysqlRunningCandidateExpectation{
			prepared:  started.Intent.Candidate,
			notBefore: started.StartedAt,
			deadline:  scope.intent.Attempt.Deadline,
		},
		verify,
	)
	if err != nil {
		return zero, err
	}
	if !matchesMySQLDirectEndpoint(observed, started) {
		return zero, invalidMySQLDirectEndpoint()
	}
	return MySQLDirectEndpointObservation{
		Started:     observed,
		StableAlias: backingendpoint.New(final.Fence.Plan.Service),
	}, nil
}

func openMySQLDirectEndpoint(input MySQLDirectEndpointInput, evidenceAt time.Time) (
	mySQLCandidateStartScope, executionplan.MySQLCandidateStartedWireObservation, error,
) {
	var zero mySQLCandidateStartScope
	var noStarted executionplan.MySQLCandidateStartedWireObservation
	started, err := executionplan.DecodeMySQLCandidateStartedReport(input.StartedReport)
	if err != nil || started.ObservedAt.After(evidenceAt) {
		return zero, noStarted, invalidMySQLDirectEndpoint()
	}
	// Physical Start occurred under the original attempt. Its committed
	// recovered observation may have been collected under a later lease.
	start, err := openMySQLCandidateStart(input.Start, started.StartedAt)
	if err != nil {
		return zero, noStarted, err
	}
	if started.Intent != (executionplan.MySQLCandidateStartWireIntent{
		Grant: start.intent.Grant, GrantRevision: start.intent.GrantRevision,
		FinalDataProof: start.intent.FinalDataProof, Candidate: start.intent.Candidate,
	}) || started.StartedAt.Before(start.verified) {
		return zero, noStarted, invalidMySQLDirectEndpoint()
	}
	identity, err := workexecution.EncodeAgentAttempt(start.intent.Attempt)
	if err != nil || !proto.Equal(identity, input.StartedReport.GetIntent().GetAttempt()) {
		return zero, noStarted, invalidMySQLDirectEndpoint()
	}
	if recovered := input.StartedReport.GetRecovered(); recovered != nil &&
		recovered.GetScope().GetForwardStartedAtUnixNano() != start.intent.Attempt.StartedAt.UnixNano() {
		return zero, noStarted, invalidMySQLDirectEndpoint()
	}
	enabled, err := executionplan.DecodeMySQLCandidateStartedAck(input.StartedAck, input.StartedReport)
	if err != nil || input.GrantRevision <= input.StartedAck.GetReceiptRevision() || input.Grant.Sequence != 5 ||
		input.Grant.Step != backingchange.SwitchEndpoint || input.Grant.Plan != enabled.Effect.Plan ||
		input.Grant.After != enabled.Proof || input.Grant.Target != enabled.Observed || input.Grant.EndpointEpoch != 0 ||
		input.Grant.FinalCommit != (workexecution.Input{}) || input.Grant.CandidateInput != (workexecution.Input{}) {
		return zero, noStarted, invalidMySQLDirectEndpoint()
	}
	return start, started, nil
}

func matchesMySQLDirectEndpoint(
	current MySQLStartedCandidate,
	original executionplan.MySQLCandidateStartedWireObservation,
) bool {
	return current.Prepared == original.Intent.Candidate && current.StartedAt.Equal(original.StartedAt) &&
		current.Network == original.Network && current.EndpointID == original.EndpointID && current.Address == original.Address
}

func invalidMySQLDirectEndpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL endpoint observation requires the exact committed start and approved Direct alias",
	)
}
