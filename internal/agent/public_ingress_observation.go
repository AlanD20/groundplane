package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type RemotePublicIngressVerifier func(context.Context, ingressexecution.NetworkRequest) (
	map[string]ingressexecution.NetworkEndpoint, error,
)

type ingressObservation struct {
	identity     remotehost.Identity
	policyDigest string
	verify       RemotePublicIngressVerifier
}

func (c *Client) SetRemotePublicIngressObserver(
	enrolled remotehost.Identity, policyDigest string, verifier RemotePublicIngressVerifier,
) error {
	if c == nil || !enrolled.Valid() || !serviceobservation.ValidPublicIngressPolicyDigest(policyDigest) ||
		verifier == nil {
		return errs.New(errs.KindValidationFailed, "remote public ingress observation requires installed Host policy")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.ingressObservation != nil || c.remoteEnrollment != enrolled {
		return errs.New(errs.KindStateConflict, "remote public ingress policy does not match this Agent enrollment")
	}
	c.ingressObservation = &ingressObservation{identity: enrolled, policyDigest: policyDigest, verify: verifier}
	return nil
}

type hostServiceObserver struct {
	service         ServiceObserver
	ingress         *ingressObservation
	postgresCatalog postgresCatalogObserver
	hostID          string
	volumeRoot      string
}

func (observer hostServiceObserver) Observe(
	ctx context.Context, request *agentpb.ObserveServices,
) (*agentpb.ServiceObservationResult, error) {
	if request.GetManagedPostgresRestorePredecessor() != nil {
		return observeManagedPostgresRestorePredecessor(
			ctx,
			observer.postgresCatalog.runner,
			observer.hostID,
			observer.volumeRoot,
			request,
		)
	}
	if request.GetPostgresRecoveryCatalog() != nil {
		return observer.postgresCatalog.observe(ctx, observer.hostID, observer.volumeRoot, request)
	}
	query := request.GetPublicIngress()
	if query == nil {
		if observer.service == nil {
			return unavailableObservation(request), nil
		}
		return observer.service.Observe(ctx, request)
	}
	if observer.ingress == nil {
		return unavailableObservation(request), nil
	}
	result, err := observer.ingress.observe(ctx, query)
	if err != nil {
		return nil, err
	}
	return &agentpb.ServiceObservationResult{RequestId: request.RequestId, PublicIngress: result}, nil
}

func (observer ingressObservation) observe(ctx context.Context, query *agentpb.ObservePublicIngress) (
	*agentpb.PublicIngressObservation, error,
) {
	input, err := serviceobservation.ReadPublicIngressRequest(query, observer.identity, observer.policyDigest)
	if err != nil {
		return nil, err
	}
	endpoints, err := observer.verify(ctx, input)
	if err != nil {
		return nil, err
	}
	return serviceobservation.PublicIngressResult(query, endpoints)
}
