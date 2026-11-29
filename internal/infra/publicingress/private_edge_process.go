package publicingress

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/netip"
	"os"
	"sync"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"golang.org/x/sync/errgroup"
)

const PrivateEdgeArgument = "public-ingress-private-edge"
const PrivateEdgeStateRoot = "/var/lib/groundplane-private-edge"
const privateEdgeManifestFile = "edge-publications.json"

type PrivateEdgeBinding struct {
	Listen    netip.AddrPort `json:"listen"`
	CaddyPeer netip.Addr     `json:"caddy_peer"`
	Egress    netip.Addr     `json:"egress"`
}

type PrivateEdgePublication = ingressexecution.PrivateEdgePublication
type PrivateEdgeManifest = ingressexecution.PrivateEdgeManifest

// RunPrivateEdgeProcess uses two read-only mounts. Caddy's activation state
// selects public routes, while a separate mount owns per-origin credentials.
func RunPrivateEdgeProcess(ctx context.Context) error {
	root, err := os.OpenRoot(PrivateEdgeStateRoot)
	if err != nil {
		return conflict("private edge state was not mounted")
	}
	defer root.Close()
	directory := &stateDirectory{root: root}
	binding, certificate, trust, err := loadPrivateEdgePolicy(directory)
	if err != nil {
		return err
	}
	journal := &privateEdgeJournal{directory: directory, egress: binding.Egress, certificate: certificate, trust: trust}
	if journal.snapshot() == nil {
		return conflict("private edge has no valid publication manifest")
	}
	activation, err := os.OpenRoot(RelayStateRoot)
	if err != nil {
		return conflict("private edge Caddy activation state was not mounted")
	}
	defer activation.Close()
	traffic := &privateEdgeTraffic{}
	if _, err := rand.Read(traffic.process[:]); err != nil {
		return err
	}
	source := &relaySource{root: activation, listen: binding.Listen, traffic: traffic}
	group, shared := errgroup.WithContext(ctx)
	group.Go(func() error { return serveRelay(shared, source, binding.CaddyPeer, journal.snapshot) })
	publications := privateEdgeObservation(source, journal.snapshot, journal.snapshotAt)
	observation := http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path == privateEdgeOriginReadinessPath {
			journal.observeOriginReadiness(response, request)
			return
		}
		publications.ServeHTTP(response, request)
	})
	group.Go(func() error { return servePrivateEdgeObservation(shared, observation) })
	return group.Wait()
}

type privateEdgeJournal struct {
	directory   *stateDirectory
	egress      netip.Addr
	certificate tls.Certificate
	trust       *x509.CertPool
	mu          sync.Mutex
	file        os.FileInfo
	observed    ingressexecution.PrivateEdgeObservation
	current     *EdgeOriginBindings
}

func (journal *privateEdgeJournal) snapshot() *EdgeOriginBindings {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	info, err := journal.directory.root.Lstat(privateEdgeManifestFile)
	if err != nil || journal.file != nil && os.SameFile(info, journal.file) {
		return journal.current
	}
	raw, found, err := journal.directory.read(privateEdgeManifestFile, maximumStateBytes)
	if err != nil || !found {
		return journal.current
	}
	defer clear(raw)
	if journal.file == nil && isNeutralPrivateEdgeManifest(raw) {
		empty, err := NewEdgeOriginBindings(nil)
		if err != nil {
			return nil
		}
		journal.current, journal.file = empty, info
		return empty
	}
	manifest, err := jcs.Decode[PrivateEdgeManifest](raw)
	if err != nil || manifest.Generation <= journal.observed.Generation {
		return journal.current
	}
	next, err := buildPrivateEdgeBindings(manifest, journal.egress, journal.certificate, journal.trust)
	if err != nil {
		return journal.current
	}
	if journal.current != nil {
		for _, prior := range journal.current.bindings {
			prior.Client.transport.CloseIdleConnections()
		}
	}
	journal.current, journal.file = next, info
	journal.observed = privateEdgeJournalIdentity(manifest.Generation, raw)
	return next
}

// Serving can retain the last valid binding across a failed read. A drain
// receipt requires the exact current file as well as its loaded bindings.
func (journal *privateEdgeJournal) snapshotAt(expected ingressexecution.PrivateEdgeObservation) *EdgeOriginBindings {
	journal.snapshot()
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.observed != expected || expected.Generation == 0 {
		return nil
	}
	raw, found, err := journal.directory.read(privateEdgeManifestFile, maximumStateBytes)
	defer clear(raw)
	if err != nil || !found || privateEdgeJournalIdentity(expected.Generation, raw) != expected {
		return nil
	}
	return journal.current
}
