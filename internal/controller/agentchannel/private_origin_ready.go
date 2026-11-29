package agentchannel

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type privateOriginPeerRegistrar interface {
	RegisterPrivateOriginPeer(context.Context, remotehost.Authorization, [16]byte, storage.Peer) error
}

func (server *Server) recordReadyWork(session *Session, generation uint64, ready *agentpb.Ready) (bool, error) {
	identity, originReady, err := server.authenticateReadyWork(session.ctx, session, generation, ready)
	if err != nil {
		return false, err
	}
	if err := server.workIdentities.RecordWorkPlatform(session.ctx, identity,
		ready.OperatingSystem, ready.Architecture, ready.ArchitectureVariant); err != nil {
		return false, err
	}
	return originReady, nil
}

func (server *Server) authenticateReadyWork(ctx context.Context, session *Session, generation uint64,
	ready *agentpb.Ready,
) (agentregistration.WorkAuthorization, bool, error) {
	var empty agentregistration.WorkAuthorization
	peer := ready.GetPrivateOriginPeer()
	if ready.GetPrivateOriginReady() != (peer != nil) || peer != nil && session.remote == nil {
		return empty, false, errs.New(
			errs.KindValidationFailed,
			"private origin Ready requires an enrolled remote Agent peer",
		)
	}
	identity, err := server.authenticatedWorkIdentity(ctx, session, generation)
	if err != nil || peer == nil {
		return identity, false, err
	}
	address, err := netip.ParseAddrPort(peer.GetAddress())
	if err != nil || address.String() != peer.GetAddress() || len(peer.GetSpki()) != 32 {
		return empty, false, errs.New(errs.KindValidationFailed, "private origin Ready has an invalid public peer")
	}
	registrar, ok := session.remote.backend.(privateOriginPeerRegistrar)
	if !ok || server.privateOrigin == nil {
		return identity, false, nil
	}
	authority, err := session.remote.workPeer(ctx, session.agentID, generation)
	if err != nil {
		return empty, false, err
	}
	process, err := session.ProcessAuthentication()
	if err != nil {
		return empty, false, err
	}
	public := storage.Peer{
		Enrollment: authority.Identity,
		Address:    address,
		DNSName:    peer.GetDnsName(),
		SPKI:       [32]byte(peer.GetSpki()),
	}
	if err := registrar.RegisterPrivateOriginPeer(ctx, authority, process.ProcessGeneration, public); err != nil {
		kind, _ := errs.KindOf(err)
		if kind == errs.KindStateConflict || kind == errs.KindRequestForbidden {
			return identity, false, nil
		}
		return empty, false, err
	}
	return identity, true, nil
}
