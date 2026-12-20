package agent

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlFenceCandidateKind = "backing_change_mysql_fence_candidate"

type mysqlFenceCandidateReadback struct {
	Evidence executionplan.MySQLFenceCandidateEvidence
	Adoption retainedMySQLAdoption
}

// lookupMySQLFenceCandidate obtains the originally verified dormant and
// isolated source identities using the active stage-2 read-only authority.
// The original stage-1 grant is never reopened on the Agent.
func (exchange *nativeExchange) lookupMySQLFenceCandidate(ctx context.Context, bound executionplan.BoundBackingChange,
	started workexecution.Attempt, fence backingchange.Effect, revision int64, volumeRoot string,
) (mysqlFenceCandidateReadback, error) {
	var zero mysqlFenceCandidateReadback
	if ctx == nil || exchange == nil || started.Executor != exchange.identity ||
		!workexecution.SameAssignment(bound.Attempt, started) {
		return zero, invalidDirectMySQLCandidate()
	}
	request, err := executionplan.EncodeMySQLFenceCandidateRequest(started, fence, revision)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	route, err := executionplan.MySQLFenceCandidateRoute(request)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFenceCandidateRequest{
			BackingChangeMysqlFenceCandidateRequest: request,
		}},
		request.GetAttempt(),
		mysqlFenceCandidateKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	proof, err := executionplan.OpenMySQLFenceCandidateDelivery(response.GetBackingChangeMysqlFenceCandidateDelivery(),
		bound, started, fence, revision, time.Now())
	if err != nil {
		return zero, err
	}
	adoption, err := openMySQLFenceAdoption(bound, started, volumeRoot, proof)
	if err != nil {
		return zero, err
	}
	if err := requireMySQLAdoptedCertificate(ctx, adoption.Request, adoption.Evidence, proof.CertificateSHA256); err != nil {
		return zero, err
	}
	return mysqlFenceCandidateReadback{Evidence: proof, Adoption: adoption}, nil
}

func requireMySQLAdoptedCertificate(ctx context.Context, request mysqlrestorecandidate.Request,
	evidence mysqlrestorecandidate.StorageTransferEvidence, expected [sha256.Size]byte,
) error {
	if expected == ([sha256.Size]byte{}) {
		return ctx.Err()
	}
	observed, err := mysqlrestorecandidate.ReadServingCertificatePin(ctx, request, evidence)
	if err != nil {
		return err
	}
	if observed != expected {
		return invalidDirectMySQLCandidate()
	}
	return ctx.Err()
}

func openMySQLFenceAdoption(bound executionplan.BoundBackingChange, started workexecution.Attempt, volumeRoot string,
	proof executionplan.MySQLFenceCandidateEvidence,
) (retainedMySQLAdoption, error) {
	var zero retainedMySQLAdoption
	target, err := mySQLCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return zero, err
	}
	retained, err := openMySQLHandoff(
		bound,
		started,
		proof.Launch,
		proof.Loader,
		&agentpb.BackingChangeMySQLHandoffObservation{
			Evidence: &agentpb.BackingChangeMySQLHandoffObservation_ShutdownIntent{ShutdownIntent: proof.Shutdown},
		},
	)
	if err != nil {
		return zero, err
	}
	observed, err := openRetainedMySQLAdoption(*retained, target, proof.Stopped, proof.Transfer, proof.Adopted)
	if err != nil {
		return zero, err
	}
	if observed == nil || observed.Evidence.Intent.Device != proof.Dormant.DataDevice ||
		observed.Evidence.Intent.Inode != proof.Dormant.DataInode || observed.Evidence.DockerVolume != proof.Dormant.DataDockerName {
		return zero, invalidMySQLHandoffReply()
	}
	return *observed, nil
}

func mySQLFenceCandidateDeliveryRoute(delivery *agentpb.BackingChangeMySQLFenceCandidateDelivery) (string, error) {
	if delivery == nil || executionplan.RejectUnknown(delivery) != nil {
		return "", invalidMySQLHandoffReply()
	}
	return executionplan.MySQLFenceCandidateRoute(delivery.GetScope())
}
