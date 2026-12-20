package backingfence

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/client"
	"google.golang.org/protobuf/proto"
)

type MySQLCandidateStartInput struct {
	FinalData      MySQLFinalDataInput
	FinalReport    *agentpb.BackingChangeMySQLFinalDataReport
	FinalAck       *agentpb.BackingChangeMySQLFinalDataAck
	Enable         backingchange.Effect
	EnableRevision int64
}

// MySQLCandidateStartIntent describes the only candidate this grant can start.
// The Controller must bind this value to the authenticated attempt and persist
// it atomically before authorizing the first Docker action.
type MySQLCandidateStartIntent struct {
	Attempt        workexecution.Attempt
	Grant          backingchange.Effect
	GrantRevision  int64
	FinalDataProof workexecution.Input
	Candidate      executionplan.MySQLFinalDataObservation
}

type MySQLCandidateStartAdmission struct {
	Intent     MySQLCandidateStartIntent
	Revision   int64
	AdmittedAt time.Time
}

type MySQLCandidateStartAuthority struct {
	Lookup func(context.Context, MySQLCandidateStartIntent) (*MySQLCandidateStartAdmission, error)
	Admit  func(context.Context, MySQLCandidateStartIntent) (MySQLCandidateStartAdmission, bool, error)
}

// MySQLStartedCandidate proves Docker lifecycle and endpoint identity. A
// later independent SQL probe is required to establish serving readiness.
type MySQLStartedCandidate struct {
	Prepared   executionplan.MySQLFinalDataObservation
	StartedAt  time.Time
	Network    string
	EndpointID string
	Address    string
}

type mySQLCandidateStartRuntime struct {
	verifyTree  func(context.Context) error
	verifyFence func(context.Context) error
	start       func(context.Context) error
	readRunning func(context.Context, MySQLCandidateStartAdmission) (MySQLStartedCandidate, error)
}

type mySQLCandidateStartScope struct {
	intent   MySQLCandidateStartIntent
	verified time.Time
	fence    executionplan.MySQLFenceObservation
}

type mysqlContainerStarter interface {
	ContainerStart(context.Context, string, client.ContainerStartOptions) (client.ContainerStartResult, error)
}

func (executor *Executor) EnableMySQLCandidate(ctx context.Context, input MySQLCandidateStartInput,
	authority MySQLCandidateStartAuthority, verifyConfiguration func(context.Context) error,
) (_ MySQLStartedCandidate, resultErr error) {
	var zero MySQLStartedCandidate
	if executor == nil || executor.docker == nil || ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLCandidateStart()
	}
	starter, ok := executor.docker.(mysqlContainerStarter)
	if !ok {
		return zero, invalidMySQLCandidateStart()
	}
	scope, err := openMySQLCandidateStart(input, time.Now())
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, scope.intent.Attempt.Deadline)
	defer cancel()
	census, prior, err := executor.openMySQLFinalDataCensus(ctx, input.FinalData.Fence, scope.fence)
	if err != nil {
		return zero, err
	}
	if census.target.ConsumerNetwork.DockerID != scope.intent.Candidate.ConsumerDockerID {
		return zero, invalidMySQLCandidateStart()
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
	verifyDormant := func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		return storage.VerifyCensusDormantStorage(
			ctx,
			input.FinalData.Fence.Origin,
			input.FinalData.Fence.Adopted,
			census.binding,
		)
	}
	runtime := mySQLCandidateStartRuntime{
		verifyTree: func(ctx context.Context) error {
			rechecked, err := executor.VerifyMySQLFinalData(ctx, input.FinalData, verifyConfiguration)
			if err != nil {
				return err
			}
			if rechecked != scope.intent.Candidate {
				return invalidMySQLCandidateStart()
			}
			return nil
		},
		verifyFence: func(ctx context.Context) error {
			return executor.verifyMySQLFinalData(
				ctx,
				input.FinalData,
				scope.fence,
				census,
				prior,
				verifyDormant,
				func(context.Context) error { return nil },
			)
		},
		start: func(ctx context.Context) error {
			_, err := starter.ContainerStart(
				ctx,
				scope.intent.Candidate.Candidate.ContainerID,
				client.ContainerStartOptions{},
			)
			return err
		},
		readRunning: func(ctx context.Context, admitted MySQLCandidateStartAdmission) (MySQLStartedCandidate, error) {
			verify := func(ctx context.Context) error {
				if err := verifyConfiguration(ctx); err != nil {
					return err
				}
				return storage.VerifyServingTransferIdentity(
					ctx,
					input.FinalData.Fence.Origin,
					input.FinalData.Fence.Adopted,
				)
			}
			return executor.readMySQLStartedCandidate(
				ctx,
				input.FinalData,
				scope.fence,
				census,
				prior,
				mysqlRunningCandidateExpectation{
					prepared:  admitted.Intent.Candidate,
					notBefore: admitted.AdmittedAt,
					deadline:  admitted.Intent.Attempt.Deadline,
				},
				verify,
			)
		},
	}
	return runMySQLCandidateStart(ctx, scope, authority, runtime)
}

func openMySQLCandidateStart(input MySQLCandidateStartInput, at time.Time) (mySQLCandidateStartScope, error) {
	var zero mySQLCandidateStartScope
	fenceProof, err := openMySQLFinalDataFence(input.FinalData, at)
	if err != nil {
		return zero, err
	}
	final, err := executionplan.DecodeMySQLFinalDataAck(input.FinalAck, input.FinalReport)
	if err != nil {
		return zero, err
	}
	report, err := executionplan.DecodeMySQLFinalDataReport(input.FinalReport)
	fenceInput := input.FinalData.Fence
	plan := fenceInput.Plan
	scope, scopeErr := executionplan.EncodeMySQLFinalDataScope(
		fenceInput.Attempt,
		input.FinalData.FinalDataGrant,
		input.FinalData.FinalDataRevision,
	)
	if err != nil || scopeErr != nil || !proto.Equal(scope, input.FinalReport.GetScope()) ||
		final.Effect != input.FinalData.FinalDataGrant ||
		input.EnableRevision <= input.FinalAck.GetReceiptRevision() ||
		report.ObservedAt.Before(fenceProof.ObservedAt) ||
		report.ObservedAt.After(at) ||
		plan.RestoreArtifact == nil ||
		report.Artifact != *plan.RestoreArtifact ||
		report.Observation.Candidate != fenceInput.Dormant ||
		!mySQLStartDataMatches(fenceInput, report.Observation) {
		return zero, invalidMySQLCandidateStart()
	}
	fence, err := executionplan.DecodeMySQLFenceReceiptAck(input.FinalData.FenceAck, input.FinalData.FenceReport)
	if err != nil {
		return zero, err
	}
	progress := backingchange.Cutover{
		Plan:     fenceInput.Attempt.Input,
		Receipts: []backingchange.Receipt{fenceInput.Verified, fence, final},
	}
	progress, err = progress.Begin(plan)
	if err != nil || progress.Pending == nil || *progress.Pending != input.Enable ||
		input.Enable.Step != backingchange.EnableCandidate || input.Enable.Sequence != 4 {
		return zero, invalidMySQLCandidateStart()
	}
	return mySQLCandidateStartScope{intent: MySQLCandidateStartIntent{
		Attempt: fenceInput.Attempt, Grant: input.Enable, GrantRevision: input.EnableRevision, FinalDataProof: final.Proof, Candidate: report.Observation,
	}, verified: report.ObservedAt, fence: fenceProof}, nil
}

func runMySQLCandidateStart(ctx context.Context, scope mySQLCandidateStartScope, authority MySQLCandidateStartAuthority,
	runtime mySQLCandidateStartRuntime,
) (MySQLStartedCandidate, error) {
	var zero MySQLStartedCandidate
	if authority.Lookup == nil || authority.Admit == nil {
		return zero, invalidMySQLCandidateStart()
	}
	intent := scope.intent
	existing, err := authority.Lookup(ctx, intent)
	if err != nil {
		return zero, err
	}
	if existing != nil {
		if !scope.validAdmission(*existing, time.Now()) {
			return zero, invalidMySQLCandidateStart()
		}
		return runtime.readRunning(ctx, *existing)
	}
	if err := runtime.verifyTree(ctx); err != nil {
		return zero, err
	}
	admitted, first, err := authority.Admit(ctx, intent)
	if err != nil {
		return zero, err
	}
	if !scope.validAdmission(admitted, time.Now()) {
		return zero, invalidMySQLCandidateStart()
	}
	if !first {
		return runtime.readRunning(ctx, admitted)
	}
	if err := runtime.verifyFence(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	startErr := runtime.start(ctx)
	observed, err := runtime.readRunning(ctx, admitted)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, invalidMySQLCandidateStart(), startErr, err)
	}
	return observed, nil
}

func (scope mySQLCandidateStartScope) validAdmission(admitted MySQLCandidateStartAdmission, at time.Time) bool {
	intent := scope.intent
	return workexecution.SameAssignment(admitted.Intent.Attempt, intent.Attempt) &&
		admitted.Intent.Attempt.StartedAt != nil && intent.Attempt.StartedAt != nil &&
		admitted.Intent.Attempt.StartedAt.Equal(
			*intent.Attempt.StartedAt,
		) && admitted.Intent.Attempt.FinishedAt == nil &&
		admitted.Intent.Grant == intent.Grant && admitted.Intent.GrantRevision == intent.GrantRevision &&
		admitted.Intent.Candidate == intent.Candidate && admitted.Intent.FinalDataProof == intent.FinalDataProof &&
		admitted.Revision > intent.GrantRevision && !admitted.AdmittedAt.Before(scope.verified) &&
		admitted.AdmittedAt.Before(intent.Attempt.Deadline) && !admitted.AdmittedAt.After(at)
}

func invalidMySQLCandidateStart() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL candidate start requires the exact committed data, fence and one-time dispatch authority",
	)
}
