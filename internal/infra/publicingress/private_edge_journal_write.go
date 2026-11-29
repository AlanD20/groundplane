package publicingress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/netip"
	"path/filepath"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PublishPrivateEdgeManifest activates exact native Work on the owned edge
// directory. The caller must already hold authenticated execution authority.
// Credentials are read for validation and remain outside the manifest.
func PublishPrivateEdgeManifest(ctx context.Context, stateRoot string, previous uint64,
	manifest PrivateEdgeManifest,
) error {
	return publishPrivateEdgeManifest(ctx, stateRoot, previous, manifest, nil)
}

type privateEdgePredecessor struct {
	digest string
	active Receipt
}

func publishPrivateEdgeManifest(ctx context.Context, stateRoot string, previous uint64,
	manifest PrivateEdgeManifest, predecessor *privateEdgePredecessor,
) error {
	if !filepath.IsAbs(stateRoot) || filepath.Clean(stateRoot) != stateRoot ||
		stateRoot == string(filepath.Separator) ||
		previous == ^uint64(0) ||
		manifest.Generation != previous+1 ||
		len(manifest.Publications) > 2*maxPrivateOriginRoutes {
		return conflict("private edge publication requires its owned directory and next generation")
	}
	directory, err := (&Store{stateRoot: stateRoot}).open(ctx)
	if err != nil {
		return err
	}
	defer directory.close()
	binding, certificate, trust, err := loadPrivateEdgePolicy(directory)
	if err != nil {
		return err
	}
	if _, err := buildPrivateEdgeBindings(
		manifest,
		binding.Egress,
		certificate,
		trust,
	); err != nil {
		return err
	}
	raw, err := encodePrivateEdgeManifest(manifest)
	if err != nil {
		return err
	}
	defer clear(raw)
	current, found, err := directory.read(privateEdgeManifestFile, maximumStateBytes)
	if err != nil {
		return err
	}
	defer clear(current)
	if err := ctx.Err(); err != nil {
		return err
	}
	if found && isNeutralPrivateEdgeManifest(current) {
		if previous != 0 || predecessor != nil &&
			(predecessor.digest != "" || !samePrivateEdgePublications(PrivateEdgeManifest{}, manifest, predecessor.active)) {
			return conflict("private edge neutral journal differs from the captured predecessor")
		}
	} else if found {
		if bytes.Equal(current, raw) {
			if err := directory.file.Sync(); err != nil {
				return errs.Wrap(errs.KindInternal, err)
			}
			return nil
		}
		loaded, err := jcs.Decode[PrivateEdgeManifest](current)
		if err != nil || loaded.Generation != previous {
			return conflict("private edge publication predecessor is invalid or changed")
		}
		if _, err := buildPrivateEdgeBindings(
			loaded,
			binding.Egress,
			certificate,
			trust,
		); err != nil {
			return conflict("private edge publication predecessor is invalid or changed")
		}
		if predecessor != nil {
			digest, err := loaded.Digest()
			if err != nil || digest != predecessor.digest ||
				!samePrivateEdgePublications(loaded, manifest, predecessor.active) {
				return conflict(
					"private edge publication changed or would drop the active predecessor",
				)
			}
		}
	} else if previous != 0 {
		return conflict("private edge publication predecessor is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return directory.replace(privateEdgeManifestFile, raw)
}

func samePrivateEdgePublications(previous, next PrivateEdgeManifest, active Receipt) bool {
	prior := make(map[PrivateEdgePublication]struct{})
	for _, item := range previous.Publications {
		if item.Capture == active {
			prior[item] = struct{}{}
		}
	}
	for _, item := range next.Publications {
		if item.Capture != active {
			continue
		}
		if _, exists := prior[item]; !exists {
			return false
		}
		delete(prior, item)
	}
	return len(prior) == 0
}

func encodePrivateEdgeManifest(manifest PrivateEdgeManifest) ([]byte, error) {
	raw, err := manifest.CanonicalBytes()
	if err != nil {
		return nil, conflict(
			"private edge publication cannot be represented within its storage bound",
		)
	}
	saved, err := jcs.Decode[PrivateEdgeManifest](raw)
	if err != nil || saved.Generation != manifest.Generation ||
		!slices.Equal(saved.Publications, manifest.Publications) {
		clear(raw)
		return nil, conflict("private edge publication cannot be represented exactly")
	}
	return raw, nil
}

func loadPrivateEdgePolicy(
	directory *stateDirectory,
) (PrivateEdgeBinding, tls.Certificate, *x509.CertPool, error) {
	raw, found, err := directory.read("binding.json", 4096)
	if err != nil || !found {
		return PrivateEdgeBinding{}, tls.Certificate{}, nil, conflict(
			"private edge binding is unavailable",
		)
	}
	defer clear(raw)
	binding, err := jcs.Decode[PrivateEdgeBinding](raw)
	if err != nil || !validPrivateOrigin(binding.Listen) ||
		binding.Listen.Port() != ingressexecution.PrivateRelayPort ||
		!privateRelayIPv4(binding.CaddyPeer) ||
		!privateRelayIPv4(binding.Egress) ||
		binding.CaddyPeer == binding.Listen.Addr() ||
		binding.Egress == binding.CaddyPeer ||
		binding.Egress == binding.Listen.Addr() {
		return PrivateEdgeBinding{}, tls.Certificate{}, nil,
			conflict(
				"private edge requires distinct approved listener, Caddy peer and egress addresses",
			)
	}
	certificate, trust, err := loadRelayCredentials(
		directory,
		"edge.pem",
		"edge-key.pem",
		"origin-roots.pem",
	)
	if err != nil {
		return PrivateEdgeBinding{}, tls.Certificate{}, nil, err
	}
	leaf, err := privateRelayCertificate(certificate, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return PrivateEdgeBinding{}, tls.Certificate{}, nil, err
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return PrivateEdgeBinding{}, tls.Certificate{}, nil, conflict(
			"private edge client certificate is not current",
		)
	}
	return binding, certificate, trust, nil
}

func buildPrivateEdgeBindings(manifest PrivateEdgeManifest, egress netip.Addr,
	certificate tls.Certificate, trust *x509.CertPool,
) (*EdgeOriginBindings, error) {
	if manifest.Generation == 0 || len(manifest.Publications) > 2*maxPrivateOriginRoutes {
		return nil, conflict("private edge publication manifest is invalid")
	}
	bindings := make([]EdgeOriginBinding, 0, len(manifest.Publications))
	for _, publication := range manifest.Publications {
		dialer, err := NewPrivateRelayDialer(
			egress,
			publication.Endpoint,
			certificate,
			trust,
			PrivateRelayPeer{
				Address:  publication.Endpoint.Addr(),
				DNSName:  publication.OriginName,
				SPKIHash: publication.OriginSPKI,
			},
		)
		if err != nil {
			return nil, err
		}
		client, err := NewPrivateOriginClient(dialer)
		if err != nil {
			return nil, err
		}
		bindings = append(
			bindings,
			EdgeOriginBinding{Capture: publication.Capture, RouteKey: publication.RouteKey,
				Origin: publication.Origin, Client: client},
		)
	}
	return NewEdgeOriginBindings(bindings)
}
