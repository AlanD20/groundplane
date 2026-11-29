package publicingress

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/netip"
	"os"

	"github.com/AlanD20/groundplane/internal/common/jcs"
)

const PrivateOriginArgument = "public-ingress-private-origin"
const PrivateOriginStateRoot = "/var/lib/groundplane-private-origin"

// PrivateOriginBinding is the explicitly approved private listener and edge
// identity staged by the destination host. Its key and trust are mounted in
// separate files and never appear in the process command or environment.
type PrivateOriginBinding struct {
	Listen      netip.AddrPort `json:"listen"`
	EdgeAddress netip.Addr     `json:"edge_address"`
	EdgeDNSName string         `json:"edge_dns_name"`
	EdgeSPKI    [32]byte       `json:"edge_spki"`
}

func RunPrivateOriginProcess(ctx context.Context) error {
	root, err := os.OpenRoot(PrivateOriginStateRoot)
	if err != nil {
		return conflict("private origin state was not mounted")
	}
	defer root.Close()
	journal, err := OpenPrivateOriginJournal(root)
	if err != nil {
		return err
	}
	binding, certificate, trust, err := loadPrivateOriginBinding(root)
	if err != nil {
		return err
	}
	return RunPrivateOrigin(ctx, binding.Listen, certificate, trust, PrivateRelayPeer{
		Address: binding.EdgeAddress, DNSName: binding.EdgeDNSName, SPKIHash: binding.EdgeSPKI,
	}, journal)
}

func loadPrivateOriginBinding(root *os.Root) (PrivateOriginBinding, tls.Certificate, *x509.CertPool, error) {
	directory := &stateDirectory{root: root}
	raw, found, err := directory.read("binding.json", 4096)
	if err != nil || !found {
		return PrivateOriginBinding{}, tls.Certificate{}, nil, conflict("private origin binding is unavailable")
	}
	binding, err := jcs.Decode[PrivateOriginBinding](raw)
	if err != nil {
		return PrivateOriginBinding{}, tls.Certificate{}, nil, conflict("private origin binding is invalid")
	}
	certificate, trust, err := loadRelayCredentials(directory, "origin.pem", "origin-key.pem", "edge-roots.pem")
	return binding, certificate, trust, err
}

func loadRelayCredentials(directory *stateDirectory, certFile, keyFile, rootsFile string,
) (tls.Certificate, *x509.CertPool, error) {
	names := [...]string{certFile, keyFile, rootsFile}
	var files [len(names)][]byte
	for index, name := range names {
		raw, found, err := directory.read(name, 64<<10)
		if err != nil || !found {
			return tls.Certificate{}, nil, conflict("private relay credentials are unavailable")
		}
		defer clear(raw)
		files[index] = raw
	}
	certificate, err := tls.X509KeyPair(files[0], files[1])
	if err != nil {
		return tls.Certificate{}, nil, conflict("private relay credentials are invalid")
	}
	trust := x509.NewCertPool()
	if !trust.AppendCertsFromPEM(files[2]) {
		return tls.Certificate{}, nil, conflict("private relay trust roots are invalid")
	}
	return certificate, trust, nil
}
