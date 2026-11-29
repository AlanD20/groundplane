package publicingress

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

const PrivateEdgeOriginReadinessArgument = "public-ingress-private-edge-origin-readiness"
const privateEdgeOriginReadinessPath = "/origin-readiness"
const privateEdgeOriginReadinessTimeout = 8 * time.Second
const maxPrivateEdgeOriginReadiness = 1024

type privateEdgeOriginReadiness struct {
	Address netip.Addr `json:"address"`
	DNSName string     `json:"dns_name"`
	SPKI    [32]byte   `json:"spki"`
	Nonce   [32]byte   `json:"nonce"`
}

func (request privateEdgeOriginReadiness) valid() bool {
	return privateRelayIPv4(request.Address) && dnsname.Valid(request.DNSName) &&
		request.SPKI != [32]byte{} && request.Nonce != [32]byte{}
}

// ObservePrivateOriginReadiness challenges the authorized peer through the
// exact running managed edge process. It observes the private path only.
func (local *Local) ObservePrivateOriginReadiness(ctx context.Context, peer PrivateRelayPeer) error {
	policy, err := local.privateEdgePolicy()
	if err != nil {
		return err
	}
	probe := privateEdgeOriginReadiness{Address: peer.Address, DNSName: peer.DNSName, SPKI: peer.SPKIHash}
	if _, err := rand.Read(probe.Nonce[:]); err != nil {
		return err
	}
	if !probe.valid() || peer.Address == policy.Binding.Egress || peer.Address == policy.Binding.Listen.Addr() ||
		peer.Address == policy.Binding.CaddyPeer {
		return conflict("private edge readiness requires an exact remote peer")
	}
	raw, err := probe.encode()
	if err != nil {
		return err
	}
	actual, err := local.runManagedEdgeProbe(ctx, policy, PrivateEdgeOriginReadinessArgument, raw,
		privateEdgeOriginReadinessTimeout+4*time.Second)
	if err != nil {
		return err
	}
	if !bytes.Equal(actual, probe.Nonce[:]) {
		return conflict("managed edge did not complete the private origin readiness challenge")
	}
	return nil
}

func (journal *privateEdgeJournal) observeOriginReadiness(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost || request.URL.EscapedPath() != privateEdgeOriginReadinessPath ||
		request.URL.RawQuery != "" || request.URL.ForceQuery {
		http.NotFound(response, request)
		return
	}
	probe, err := readPrivateEdgeOriginReadiness(request.Body)
	if err != nil {
		http.Error(response, "Invalid private readiness request", http.StatusBadRequest)
		return
	}
	peer := PrivateRelayPeer{Address: probe.Address, DNSName: probe.DNSName, SPKIHash: probe.SPKI}
	dialer, err := NewPrivateRelayDialer(
		journal.egress,
		netip.AddrPortFrom(probe.Address, ingressexecution.PrivateRelayPort),
		journal.certificate,
		journal.trust,
		peer,
	)
	if err != nil {
		http.Error(response, "Invalid private readiness peer", http.StatusBadRequest)
		return
	}
	client, err := NewPrivateOriginClient(dialer)
	if err != nil {
		http.Error(response, "Invalid private readiness peer", http.StatusBadRequest)
		return
	}
	defer client.transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(request.Context(), privateEdgeOriginReadinessTimeout)
	defer cancel()
	if err := client.ProbeReadiness(ctx); err != nil {
		http.Error(response, "Private origin unavailable", http.StatusConflict)
		return
	}
	response.Header().Set("Content-Type", "application/octet-stream")
	response.Header().Set("Cache-Control", "no-store")
	_, _ = response.Write(probe.Nonce[:])
}

// RunPrivateEdgeOriginReadiness passes one closed request to the edge's
// root-only Unix socket. The edge process owns credentials and the private dial.
func RunPrivateEdgeOriginReadiness(ctx context.Context, input io.Reader, output io.Writer) error {
	probe, err := readPrivateEdgeOriginReadiness(input)
	if err != nil {
		return err
	}
	raw, err := probe.encode()
	if err != nil {
		return err
	}
	actual, err := callPrivateEdgeObservation(ctx, privateEdgeOriginReadinessPath, raw, false,
		privateEdgeOriginReadinessTimeout+2*time.Second)
	if err != nil || !bytes.Equal(actual, probe.Nonce[:]) {
		return conflict("private edge origin readiness is unavailable")
	}
	_, err = output.Write(actual)
	return err
}

func readPrivateEdgeOriginReadiness(input io.Reader) (privateEdgeOriginReadiness, error) {
	raw, err := io.ReadAll(io.LimitReader(input, maxPrivateEdgeOriginReadiness+1))
	if err != nil || len(raw) > maxPrivateEdgeOriginReadiness {
		return privateEdgeOriginReadiness{}, conflict("private edge readiness request exceeds its bound")
	}
	probe, err := jcs.Decode[privateEdgeOriginReadiness](raw)
	if err != nil || !probe.valid() {
		return privateEdgeOriginReadiness{}, conflict("invalid private edge readiness request")
	}
	return probe, nil
}

func (probe privateEdgeOriginReadiness) encode() ([]byte, error) {
	raw, err := json.Marshal(probe)
	if err != nil {
		return nil, err
	}
	return jcs.Canonicalize(raw)
}
