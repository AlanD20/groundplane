package ingressexecution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MaximumPrivateEdgeBytes = 256 << 10
const MaximumPrivateEdgePublications = 512
const maximumExactGeneration = 1<<53 - 1

// PrivateEdgeUpdate captures the exact next manifest and the digest of its
// predecessor. The Agent cannot select new routes or credentials at Apply.
type PrivateEdgeUpdate struct {
	PreviousGeneration uint64              `json:"previous_generation"`
	PreviousDigest     string              `json:"previous_digest,omitempty"`
	Manifest           PrivateEdgeManifest `json:"manifest"`
}

type PrivateEdgeManifest struct {
	Generation   uint64                   `json:"generation"`
	Publications []PrivateEdgePublication `json:"publications"`
}

// PrivateEdgeObservation identifies durable edge state independently of Caddy.
// A present zero value records that the owned journal contains no manifest.
type PrivateEdgeObservation struct {
	Generation uint64 `json:"generation"`
	Digest     string `json:"digest,omitempty"`
}

func (observation PrivateEdgeObservation) Valid() bool {
	if observation.Generation == 0 {
		return observation.Digest == ""
	}
	return observation.Generation <= maximumExactGeneration &&
		privateManifestDigestValid(observation.Digest)
}

func (manifest PrivateEdgeManifest) Observation() (PrivateEdgeObservation, error) {
	digest, err := manifest.Digest()
	if err != nil {
		return PrivateEdgeObservation{}, err
	}
	return PrivateEdgeObservation{Generation: manifest.Generation, Digest: digest}, nil
}

type PrivateEdgePublication struct {
	Capture    Receipt            `json:"capture"`
	RouteKey   string             `json:"route_key"`
	Origin     PrivateOriginRoute `json:"origin"`
	Endpoint   netip.AddrPort     `json:"endpoint"`
	OriginName string             `json:"origin_name"`
	OriginSPKI [32]byte           `json:"origin_spki"`
}

type PrivateOriginRoute struct {
	Token       [32]byte       `json:"token"`
	Revision    uint64         `json:"revision"`
	Host        string         `json:"host"`
	Path        string         `json:"path"`
	ReleaseID   string         `json:"release_id"`
	ProxyDigest string         `json:"proxy_digest"`
	Workload    netip.AddrPort `json:"workload"`
	Serving     bool           `json:"serving"`
}

func (update PrivateEdgeUpdate) ValidateFor(candidate, predecessor Receipt) error {
	if !candidate.Valid() || !predecessor.Valid() || candidate.RuntimeID != predecessor.RuntimeID ||
		candidate.Revision <= predecessor.Revision || candidate.Revision > maximumExactGeneration ||
		update.PreviousGeneration >= maximumExactGeneration ||
		update.Manifest.Generation != update.PreviousGeneration+1 || update.Manifest.Publications == nil ||
		update.PreviousGeneration == 0 && update.PreviousDigest != "" ||
		update.PreviousGeneration > 0 && !privateManifestDigestValid(update.PreviousDigest) {
		return invalidPrivateEdge()
	}
	for _, publication := range update.Manifest.Publications {
		if publication.Capture != candidate && publication.Capture != predecessor ||
			!publication.Origin.Serving {
			return invalidPrivateEdge()
		}
		if update.PreviousGeneration == 0 && publication.Capture == predecessor {
			return invalidPrivateEdge()
		}
	}
	raw, err := update.Manifest.CanonicalBytes()
	clear(raw)
	return err
}

func (manifest PrivateEdgeManifest) Digest() (string, error) {
	raw, err := manifest.CanonicalBytes()
	if err != nil {
		return "", err
	}
	defer clear(raw)
	digest := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}

func (manifest PrivateEdgeManifest) CanonicalBytes() ([]byte, error) {
	if manifest.Generation == 0 || manifest.Generation > maximumExactGeneration ||
		len(manifest.Publications) > MaximumPrivateEdgePublications {
		return nil, invalidPrivateEdge()
	}
	type routeAtReceipt struct {
		receipt    Receipt
		host, path string
	}
	type keyAtReceipt struct {
		receipt Receipt
		key     string
	}
	seen := make(map[routeAtReceipt]bool, len(manifest.Publications))
	keys := make(map[keyAtReceipt]bool, len(manifest.Publications))
	for _, publication := range manifest.Publications {
		origin := publication.Origin
		key := routeAtReceipt{receipt: publication.Capture, host: origin.Host, path: origin.Path}
		bindingKey := keyAtReceipt{receipt: publication.Capture, key: publication.RouteKey}
		if seen[key] || keys[bindingKey] || !publication.Capture.Valid() ||
			publication.Capture.Revision > maximumExactGeneration ||
			!ValidPrivateRouteKey(publication.RouteKey) ||
			!privateSocket(publication.Endpoint) ||
			!dnsname.Valid(publication.OriginName) ||
			publication.OriginSPKI == [32]byte{} ||
			!origin.valid() {
			return nil, invalidPrivateEdge()
		}
		seen[key] = true
		keys[bindingKey] = true
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		return nil, errs.Wrap(errs.KindValidationFailed, err)
	}
	defer clear(encoded)
	raw, err := jcs.Canonicalize(encoded)
	if err != nil || len(raw) > MaximumPrivateEdgeBytes {
		clear(raw)
		return nil, invalidPrivateEdge()
	}
	return raw, nil
}

func ValidPrivateRouteKey(key string) bool {
	return len(key) == 64 && validHex(key)
}

func (origin PrivateOriginRoute) valid() bool {
	return origin.Token != [32]byte{} && origin.Revision > 0 && origin.Revision <= maximumExactGeneration &&
		dnsname.Valid(origin.Host) && strings.Contains(origin.Host, ".") && privateRoutePath(origin.Path) &&
		ids.Validate(ids.KindDeployment, origin.ReleaseID) == nil && len(origin.ProxyDigest) == 64 &&
		validHex(origin.ProxyDigest) &&
		privateSocket(origin.Workload)
}

func privateSocket(address netip.AddrPort) bool {
	return address.Addr().Is4() && address.Addr().IsPrivate() && address.Port() != 0
}

func privateRoutePath(path string) bool {
	path = strings.TrimSuffix(path, "*")
	if !strings.HasPrefix(path, "/") || len(path) > 2048 ||
		strings.ContainsAny(path, "%\\*?#\r\n") ||
		strings.Contains(path, "//") {
		return false
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func privateManifestDigestValid(digest string) bool {
	return len(digest) == 71 && strings.HasPrefix(digest, "sha256:") && validHex(digest[7:])
}

func invalidPrivateEdge() error {
	return errs.New(
		errs.KindValidationFailed,
		"private edge publication differs from its captured ingress authority",
	)
}
