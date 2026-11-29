package ingressexecution

import (
	"net/netip"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const privateEdgeWireField = 9 // PublicIngressAssignment.private_edge in proto/agent.proto.

func privateEdgeFieldSize(update *agentpb.PrivateEdgeUpdate) int {
	if update == nil {
		return 0
	}
	return protowire.SizeTag(privateEdgeWireField) + protowire.SizeBytes(proto.Size(update))
}

func encodePrivateEdgeUpdate(update *PrivateEdgeUpdate) (*agentpb.PrivateEdgeUpdate, error) {
	if update == nil {
		return nil, nil
	}
	publications := make([]*agentpb.PrivateEdgePublication, len(update.Manifest.Publications))
	for index, publication := range update.Manifest.Publications {
		origin := publication.Origin
		publications[index] = &agentpb.PrivateEdgePublication{
			Capture:  encodeReceipt(&publication.Capture),
			RouteKey: publication.RouteKey,
			Endpoint: publication.Endpoint.String(), OriginName: publication.OriginName,
			OriginSpki: append([]byte(nil), publication.OriginSPKI[:]...),
			Origin: &agentpb.PrivateOriginRoute{
				Token: append([]byte(nil), origin.Token[:]...), Revision: origin.Revision, Host: origin.Host,
				Path: origin.Path, ReleaseId: origin.ReleaseID, ProxyDigest: origin.ProxyDigest,
				Workload: origin.Workload.String(), Serving: origin.Serving,
			},
		}
	}
	message := &agentpb.PrivateEdgeUpdate{
		PreviousGeneration: update.PreviousGeneration, PreviousDigest: update.PreviousDigest,
		Manifest: &agentpb.PrivateEdgeManifest{Generation: update.Manifest.Generation, Publications: publications},
	}
	if privateEdgeFieldSize(message) > MaximumPrivateEdgeBytes {
		return nil, invalidTransport()
	}
	return message, nil
}

func decodePrivateEdgeUpdate(message *agentpb.PrivateEdgeUpdate) (*PrivateEdgeUpdate, error) {
	if message == nil {
		return nil, nil
	}
	manifest := message.GetManifest()
	if manifest == nil || len(manifest.Publications) > MaximumPrivateEdgePublications {
		return nil, invalidTransport()
	}
	publications := make([]PrivateEdgePublication, len(manifest.Publications))
	for index, publication := range manifest.Publications {
		decoded, err := decodePrivateEdgePublication(publication)
		if err != nil {
			return nil, err
		}
		publications[index] = decoded
	}
	return &PrivateEdgeUpdate{
		PreviousGeneration: message.PreviousGeneration, PreviousDigest: message.PreviousDigest,
		Manifest: PrivateEdgeManifest{Generation: manifest.Generation, Publications: publications},
	}, nil
}

func decodePrivateEdgePublication(message *agentpb.PrivateEdgePublication) (PrivateEdgePublication, error) {
	var publication PrivateEdgePublication
	origin := message.GetOrigin()
	if origin == nil || len(origin.Token) != 32 || len(message.OriginSpki) != 32 {
		return publication, invalidTransport()
	}
	capture := decodeReceipt(message.Capture)
	if capture == nil || !capture.Valid() {
		return publication, invalidTransport()
	}
	endpoint, endpointValid := privateEdgeWireAddress(message.Endpoint)
	workload, workloadValid := privateEdgeWireAddress(origin.Workload)
	if !ValidPrivateRouteKey(message.RouteKey) || !endpointValid || !workloadValid {
		return publication, invalidTransport()
	}
	return PrivateEdgePublication{
		Capture: *capture, RouteKey: message.RouteKey, Endpoint: endpoint,
		OriginName: message.OriginName, OriginSPKI: [32]byte(message.OriginSpki),
		Origin: PrivateOriginRoute{
			Token: [32]byte(origin.Token), Revision: origin.Revision, Host: origin.Host, Path: origin.Path,
			ReleaseID: origin.ReleaseId, ProxyDigest: origin.ProxyDigest, Workload: workload, Serving: origin.Serving,
		},
	}, nil
}

func privateEdgeWireAddress(value string) (netip.AddrPort, bool) {
	address, err := netip.ParseAddrPort(value)
	return address, err == nil && address.String() == value && privateSocket(address)
}
