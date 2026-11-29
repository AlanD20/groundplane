package publicingress

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

func TestPublishPrivateEdgeManifestRequiresExactGenerationAndReplay(t *testing.T) {
	root, initial := privateEdgeWriterFixture(t)
	ctx := t.Context()
	if err := PublishPrivateEdgeManifest(ctx, root, 0, initial); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, privateEdgeManifestFile)
	before, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishPrivateEdgeManifest(ctx, root, 0, initial); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(file)
	if err != nil || !os.SameFile(before, after) || after.Mode().Perm() != 0o600 {
		t.Fatalf("exact replay rewrote the manifest or lost its permissions: %v", err)
	}
	changed := initial
	changed.Publications = append([]PrivateEdgePublication(nil), initial.Publications...)
	changed.Publications[0].Origin.Serving = false
	if err := PublishPrivateEdgeManifest(ctx, root, 0, changed); err == nil {
		t.Fatal("a second intent replaced the committed generation")
	}
	// A sealed Caddy route with a missing private publication fails closed.
	// An authorized new generation may therefore omit a withdrawn route.
	empty := PrivateEdgeManifest{Generation: 2, Publications: []PrivateEdgePublication{}}
	if err := PublishPrivateEdgeManifest(ctx, root, 1, empty); err != nil {
		t.Fatal(err)
	}
	if err := PublishPrivateEdgeManifest(ctx, root, 0, initial); err == nil {
		t.Fatal("superseded activation rolled back a newer generation")
	}
	if got := readEdgeWriterManifest(
		t,
		root,
	); got.Generation != empty.Generation ||
		len(got.Publications) != 0 {
		t.Fatal("new generation was not published")
	}
}

func TestPublishPrivateEdgeManifestRejectsDamagedPredecessorAndInvalidPolicy(t *testing.T) {
	root, initial := privateEdgeWriterFixture(t)
	ctx := t.Context()
	path := filepath.Join(root, privateEdgeManifestFile)
	invalid := initial
	invalid.Publications = append([]PrivateEdgePublication(nil), initial.Publications...)
	invalid.Publications[0].Capture.Revision = 0
	if err := PublishPrivateEdgeManifest(ctx, root, 0, invalid); err == nil {
		t.Fatal("an unsealed capture was accepted")
	}
	invalid.Publications[0] = initial.Publications[0]
	invalid.Publications[0].OriginSPKI = [32]byte{}
	if err := PublishPrivateEdgeManifest(ctx, root, 0, invalid); err == nil {
		t.Fatal("an unpinned private peer was accepted")
	}
	invalid.Publications[0] = initial.Publications[0]
	invalid.Publications[0].Origin.Revision = (1 << 53) + 1
	if err := PublishPrivateEdgeManifest(ctx, root, 0, invalid); err == nil {
		t.Fatal("a publication revision that cannot round-trip was accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("failed publication left an activation file: %v", err)
	}
	if err := PublishPrivateEdgeManifest(ctx, root, 0, initial); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(root, "edge-key.pem")
	keyBefore, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	invalid = initial
	invalid.Publications = append([]PrivateEdgePublication(nil), initial.Publications...)
	invalid.Publications[0].OriginName = ""
	encoded, err := json.Marshal(invalid)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := jcs.Canonicalize(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	next := PrivateEdgeManifest{Generation: 2}
	if err := PublishPrivateEdgeManifest(ctx, root, 1, next); err == nil {
		t.Fatal("native activation replaced a damaged predecessor of the expected generation")
	}
	kept, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(kept, raw) {
		t.Fatalf("damaged predecessor was overwritten: %v", err)
	}
	keyAfter, err := os.ReadFile(keyPath)
	if err != nil || !bytes.Equal(keyBefore, keyAfter) {
		t.Fatalf("manifest operation changed provisioned credentials: %v", err)
	}
	if err := os.Chmod(keyPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := PublishPrivateEdgeManifest(ctx, root, 0, initial); err == nil {
		t.Fatal("native activation accepted an unsafe credential file")
	}
}

func TestStagePrivateEdgeManifestPreservesActiveBindings(t *testing.T) {
	root, initial := privateEdgeWriterFixture(t)
	ctx := t.Context()
	if err := PublishPrivateEdgeManifest(ctx, root, 0, initial); err != nil {
		t.Fatal(err)
	}
	digest, err := initial.Digest()
	if err != nil {
		t.Fatal(err)
	}
	active := initial.Publications[0]
	candidate := active
	candidate.Capture.Revision++
	next := PrivateEdgeManifest{Generation: 2, Publications: []PrivateEdgePublication{candidate}}
	predecessor := privateEdgePredecessor{digest: digest, active: active.Capture}
	if err := publishPrivateEdgeManifest(ctx, root, 1, next, &predecessor); err == nil {
		t.Fatal("staging withdrew the still-serving binding")
	}
	next.Publications = append(next.Publications, active)
	wrongDigest := privateEdgePredecessor{digest: candidate.Capture.Digest, active: active.Capture}
	if err := publishPrivateEdgeManifest(ctx, root, 1, next, &wrongDigest); err == nil {
		t.Fatal("staging replaced a manifest with the wrong predecessor digest")
	}
	if got := readEdgeWriterManifest(
		t,
		root,
	); got.Generation != 1 || len(got.Publications) != 1 ||
		got.Publications[0] != active {
		t.Fatal("failed staging altered the serving manifest")
	}
	for range 2 {
		if err := publishPrivateEdgeManifest(ctx, root, 1, next, &predecessor); err != nil {
			t.Fatal(err)
		}
	}
	if got := readEdgeWriterManifest(
		t,
		root,
	); got.Generation != 2 || len(got.Publications) != 2 ||
		got.Publications[1] != active {
		t.Fatal("staged manifest did not preserve the active binding")
	}
}

func privateEdgeWriterFixture(t *testing.T) (string, PrivateEdgeManifest) {
	t.Helper()
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	ca, signer, _ := relayTestCA(t)
	client := relayTestLeaf(t, ca, signer, "edge.gp.test", x509.ExtKeyUsageClientAuth, 2)
	origin := relayTestLeaf(t, ca, signer, "origin.gp.test", x509.ExtKeyUsageServerAuth, 3)
	endpoint := netip.AddrPortFrom(
		netip.MustParseAddr("10.33.0.11"),
		ingressexecution.PrivateRelayPort,
	)
	peer := relayTestPeer(endpoint.Addr(), origin)
	key, err := x509.MarshalPKCS8PrivateKey(client.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := json.Marshal(PrivateEdgeBinding{
		Listen: netip.AddrPortFrom(
			netip.MustParseAddr("10.90.0.1"),
			ingressexecution.PrivateRelayPort,
		),
		CaddyPeer: netip.MustParseAddr("10.90.0.2"),
		Egress:    netip.MustParseAddr("10.33.0.10"),
	})
	if err != nil {
		t.Fatal(err)
	}
	binding, err = jcs.Canonicalize(binding)
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"binding.json":     binding,
		"edge.pem":         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: client.Certificate[0]}),
		"edge-key.pem":     pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
		"origin-roots.pem": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}),
	} {
		if err := os.WriteFile(filepath.Join(root, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root, PrivateEdgeManifest{Generation: 1, Publications: []PrivateEdgePublication{
		{
			Capture: Receipt{
				RuntimeID: strings.Repeat("a", 64),
				Revision:  11,
				Digest:    "sha256:" + strings.Repeat("b", 64),
			},
			RouteKey:   strings.Repeat("c", 64),
			Origin:     privateOriginFixture(),
			Endpoint:   endpoint,
			OriginName: peer.DNSName,
			OriginSPKI: peer.SPKIHash,
		},
	}}
}

func readEdgeWriterManifest(t *testing.T, root string) PrivateEdgeManifest {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, privateEdgeManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := jcs.Decode[PrivateEdgeManifest](raw)
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}
