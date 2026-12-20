package backingchange

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func mysqlReplacementServingAccessKey(workID string, lease int64) string {
	return StateKey(workID) + "/mysql-replacement-serving-access/" + strconv.FormatInt(lease, 10)
}

// PrepareInterruptedMySQLServingAccess reopens only the reviewed consumer
// cohort on the exact pending VerifyServing grant and current readback lease.
// The caller must fence the authenticated session before serving the exchange.
func (repository *Repository) PrepareInterruptedMySQLServingAccess(
	ctx context.Context,
	ref AttemptRef,
	revision, endpointRevision int64,
	wire *agentpb.BackingChangeMySQLServingReport,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedMySQLServingAccess, error) {
	var zero PreparedMySQLServingAccess
	scope, observation, err := executionplan.OpenMySQLVerifyServingReadbackReport(
		&agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: wire}, replacement)
	if err != nil || scope.EndpointRevision != endpointRevision || observation.ObservedAt.After(at) ||
		observation.AccessProofRevision != 0 || scope.Forward.ID != ref.AttemptID || scope.Forward.Executor != ref.Executor {
		return zero, invalidMySQLVerifyServing()
	}
	lease, err := repository.ReadInterruptedMySQLVerifyServingReadback(
		ctx,
		ref,
		revision,
		replacement,
		scope.LeaseRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer lease.Inspection.Clear()
	if !lease.AdmittedAt.Equal(scope.AdmittedAt) || !lease.ExpiresAt.Equal(scope.ExpiresAt) ||
		lease.Inspection.GrantRevision != scope.GrantRevision || lease.Inspection.EndpointRevision != scope.EndpointRevision ||
		!proto.Equal(lease.Inspection.Assignment.GetVerifiedMysqlEndpoint(), wire.GetRecovered().GetEndpoint()) {
		return zero, invalidMySQLVerifyServing()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt, plan := loaded.view.Attempt.Attempt, loaded.state.Plan
	if !workexecution.SameAssignment(scope.Forward, attempt) || attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) || plan.RestoreArtifact == nil ||
		observation.Source != *plan.RestoreArtifact || observation.Consumers != plan.Consumers {
		return zero, invalidMySQLVerifyServing()
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	reviewed, err := repository.readPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	if err != nil {
		return zero, err
	}
	var candidateRevision int64
	for _, guard := range lease.Change.Conditions {
		if guard.Key == mysqlInstanceAccessProofKey(ref.WorkID) {
			candidateRevision = guard.ModRevision
			break
		}
	}
	rawPin := lease.Inspection.Assignment.GetVerifiedMysqlFinalData().
		GetDelivery().
		GetCandidate().
		GetCertificateSha256()
	var certificate [32]byte
	if len(inputs.Access) != 0 {
		if candidateRevision <= 0 || candidateRevision >= endpointRevision || len(rawPin) != len(certificate) {
			reviewed.Clear()
			return zero, invalidMySQLVerifyServing()
		}
		copy(certificate[:], rawPin)
	} else if candidateRevision != 0 || len(rawPin) != 0 {
		reviewed.Clear()
		return zero, invalidMySQLVerifyServing()
	}
	guards, err := keyvalue.MergeExactGuards(lease.Change.Conditions, []keyvalue.Condition{inputGuard})
	if err != nil {
		reviewed.Clear()
		return zero, err
	}
	endpoint := MySQLDirectEndpointEvidence{
		Revision:   endpointRevision,
		Conditions: guards,
		Request: MySQLDirectEndpointRequest{
			ObservedAt: wire.GetRecovered().GetEndpoint().GetReport().GetObservedAt().AsTime(),
		},
	}
	access, err := repository.openMySQLServingAccessRecord(
		ctx,
		ref,
		revision,
		endpoint,
		MySQLVerifyServingRequest(observation),
		candidateRevision,
		certificate,
		reviewed,
		mysqlReplacementServingAccessKey(ref.WorkID, scope.LeaseRevision),
		scope.LeaseRevision,
		at,
	)
	if err != nil {
		reviewed.Clear()
	}
	return access, err
}
