package agent

import (
	"context"
	"crypto/sha256"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type mysqlServingEndpointObserver func(context.Context) (backingfence.MySQLDirectEndpointObservation, error)
type mysqlServingCertificateObserver func(context.Context) ([sha256.Size]byte, error)

type mysqlServingCredentialSource func(context.Context, composehelper.MySQLRestoreCredentialGeneration, func([]byte) error) error
type mysqlServingConsumerProbe func(context.Context, mysql84execution.ServingConsumerProbe, []byte) error

func (exchange *nativeExchange) verifyMySQLServingAccess(ctx context.Context, endpoint mysqlDirectEndpointReadback,
	report *agentpb.BackingChangeMySQLServingReport, observe mysqlServingEndpointObserver,
) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	serving, err := executionplan.DecodeMySQLServingReport(report)
	if err != nil {
		return 0, err
	}
	expected, err := observe(ctx)
	if err != nil {
		return 0, err
	}
	if expected.Started.Prepared.Storage.ServerUUID != serving.ServerUUID {
		return 0, invalidDirectMySQLCandidate()
	}
	requireSameEndpoint := func(ctx context.Context) error {
		current, err := observe(ctx)
		if err != nil {
			return err
		}
		if current != expected {
			return invalidDirectMySQLCandidate()
		}
		return ctx.Err()
	}
	lookup := &agentpb.BackingChangeMySQLServingAccessRequest{
		Scope: proto.CloneOf(report), EndpointRevision: endpoint.Ack.GetReceiptRevision(),
		Action: &agentpb.BackingChangeMySQLServingAccessRequest_Lookup{Lookup: true},
	}
	ack, err := exchange.mySQLServingAccessExchange(ctx, lookup)
	if err != nil {
		return 0, err
	}
	fence := endpoint.Input.Start.FinalData.Fence
	certificate := func(ctx context.Context) ([sha256.Size]byte, error) {
		return mysqlrestorecandidate.ReadServingCertificatePin(ctx, fence.Origin, fence.Adopted)
	}
	if ack.GetProofRevision() != 0 {
		pin := [sha256.Size]byte(ack.GetCertificateSha256())
		return ack.GetProofRevision(), requireMySQLServingCertificate(ctx, requireSameEndpoint, certificate, pin)
	}
	request := proto.CloneOf(lookup)
	request.Action = &agentpb.BackingChangeMySQLServingAccessRequest_Review{Review: true}
	ack, err = exchange.mySQLServingAccessExchange(ctx, request)
	if err != nil {
		return 0, err
	}
	wireReview := ack.GetReview()
	review, err := openMySQLPrivateAccessReview(wireReview, serving.Consumers)
	if err != nil {
		return 0, err
	}
	if len(review.Credentials) == 0 {
		return 0, requireSameEndpoint(ctx)
	}
	pin := [sha256.Size]byte(ack.GetCertificateSha256())
	err = probeMySQLServingAccess(
		ctx,
		expected,
		serving,
		review,
		pin,
		requireSameEndpoint,
		certificate,
		func(ctx context.Context, generation composehelper.MySQLRestoreCredentialGeneration, use func([]byte) error) error {
			return exchange.openMySQLServingCredential(ctx, request, wireReview, generation, use)
		},
		mysql84execution.ProbeServingConsumer,
	)
	if err != nil {
		return 0, err
	}
	proof := proto.CloneOf(request)
	proof.Scope.ObservedAt = timestamppb.New(time.Now().UTC())
	proof.Action = &agentpb.BackingChangeMySQLServingAccessRequest_Prove{Prove: wireReview.GetReference()}
	ack, err = exchange.mySQLServingAccessExchange(ctx, proof)
	if err != nil {
		return 0, err
	}
	if [sha256.Size]byte(ack.GetCertificateSha256()) != pin {
		return 0, invalidDirectMySQLCandidate()
	}
	return ack.GetProofRevision(), requireMySQLServingCertificate(ctx, requireSameEndpoint, certificate, pin)
}

func probeMySQLServingAccess(
	ctx context.Context,
	expected backingfence.MySQLDirectEndpointObservation,
	serving executionplan.MySQLServingWireObservation,
	review composehelper.MySQLRestoreAccessReview,
	pin [sha256.Size]byte,
	observe func(context.Context) error,
	certificate mysqlServingCertificateObserver,
	use mysqlServingCredentialSource,
	probe mysqlServingConsumerProbe,
) error {
	address, err := netip.ParseAddr(expected.Started.Address)
	if err != nil || !address.Is4() || !address.IsPrivate() || review.Closure != serving.Consumers ||
		len(review.Credentials) == 0 {
		return invalidDirectMySQLCandidate()
	}
	byAttach := make(map[string]string, len(review.Credentials))
	for _, owner := range review.Credentials {
		byAttach[owner.Generation.AttachID] = owner.Database
	}
	for _, owner := range review.Credentials {
		databases := []string{owner.Database}
		for _, grant := range owner.GrantAttachIDs {
			database, found := byAttach[grant]
			if !found {
				return invalidDirectMySQLCandidate()
			}
			databases = append(databases, database)
		}
		input := mysql84execution.ServingConsumerProbe{Address: address, Account: owner.Account, Databases: databases,
			ServerVersion: serving.ServerVersion, ServerUUID: serving.ServerUUID, CertificateSHA256: pin}
		if err := requireMySQLServingCertificate(ctx, observe, certificate, pin); err != nil {
			return err
		}
		called, complete := false, false
		err := use(ctx, owner.Generation, func(password []byte) error {
			if called {
				complete = false
				return invalidDirectMySQLCandidate()
			}
			called = true
			if err := requireMySQLServingCertificate(ctx, observe, certificate, pin); err != nil {
				return err
			}
			if err := probe(ctx, input, password); err != nil {
				return err
			}
			if err := requireMySQLServingCertificate(ctx, observe, certificate, pin); err != nil {
				return err
			}
			complete = true
			return nil
		})
		if err != nil {
			return err
		}
		if !complete {
			return invalidDirectMySQLCandidate()
		}
	}
	return requireMySQLServingCertificate(ctx, observe, certificate, pin)
}

func requireMySQLServingCertificate(
	ctx context.Context,
	observe func(context.Context) error,
	certificate mysqlServingCertificateObserver,
	expected [sha256.Size]byte,
) error {
	if err := observe(ctx); err != nil {
		return err
	}
	actual, err := certificate(ctx)
	if err != nil {
		return err
	}
	if actual != expected || actual == ([sha256.Size]byte{}) {
		return invalidDirectMySQLCandidate()
	}
	return ctx.Err()
}

func (exchange *nativeExchange) openMySQLServingCredential(
	ctx context.Context,
	base *agentpb.BackingChangeMySQLServingAccessRequest,
	review *agentpb.BackingChangeMySQLPrivateAccessReview,
	generation composehelper.MySQLRestoreCredentialGeneration,
	consume func([]byte) error,
) error {
	if !matchesMySQLReviewedCredential(review, generation) || consume == nil {
		return invalidMySQLPrivateAccess()
	}
	recipient, err := ageinfra.GenerateKeypair()
	if err != nil {
		return err
	}
	request := proto.CloneOf(base)
	request.Action = &agentpb.BackingChangeMySQLServingAccessRequest_Password{
		Password: &agentpb.BackingChangeMySQLPrivateAccessPassword{
			Review: review.GetReference(), AttachId: generation.AttachID, Recipient: recipient.Recipient,
		},
	}
	binding, err := executionplan.MySQLServingAccessPasswordBinding(request)
	if err != nil {
		return err
	}
	ack, err := exchange.mySQLServingAccessExchange(ctx, request)
	if err != nil {
		return err
	}
	defer executionplan.ClearMySQLServingAccessAck(ack)
	return useMySQLAccessPasswordEnvelope(ctx, ack.GetCiphertext(), recipient, binding, consume)
}

func (exchange *nativeExchange) mySQLServingAccessExchange(
	ctx context.Context,
	request *agentpb.BackingChangeMySQLServingAccessRequest,
) (*agentpb.BackingChangeMySQLServingAccessAck, error) {
	route, err := executionplan.MySQLServingAccessRoute(request)
	if err != nil {
		return nil, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlServingAccessRequest{
			BackingChangeMysqlServingAccessRequest: request,
		}},
		request.GetScope().GetGrant().GetAttempt(),
		executionplan.MySQLServingAccessExchangeKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	ack := reply.GetBackingChangeMysqlServingAccessAck()
	if err := executionplan.OpenMySQLServingAccessAck(ack, request); err != nil {
		executionplan.ClearMySQLServingAccessAck(ack)
		return nil, err
	}
	return ack, nil
}

func mySQLServingAccessResponseRoute(ack *agentpb.BackingChangeMySQLServingAccessAck,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	request := ack.GetAccepted()
	route, err := executionplan.MySQLServingAccessRoute(request)
	if err == nil {
		err = executionplan.OpenMySQLServingAccessAck(ack, request)
	}
	if err != nil {
		executionplan.ClearMySQLServingAccessAck(ack)
		return nil, "", "", true, err
	}
	return request.GetScope().GetGrant().GetAttempt(), executionplan.MySQLServingAccessExchangeKind, route, true, nil
}
