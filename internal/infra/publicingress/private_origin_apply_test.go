package publicingress

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

func TestPrivateOriginNativePublishPreservesExactIncumbentsAndDigest(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	directory, err := (&Store{stateRoot: root}).open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.close()

	original := ingressexecution.PrivateOriginRoute(privateOriginFixture())
	first := newNativeOriginPlan(original)
	unsafe := errors.New("runtime exists without a journal")
	if err := publishOriginManifest(ctx, directory, first, func(context.Context, bool) error { return unsafe }); !errors.Is(
		err,
		unsafe,
	) {
		t.Fatalf("initial publication skipped the runtime absence check: %v", err)
	}
	if _, observed, err := readOriginManifest(directory); err != nil || observed.Generation != 0 {
		t.Fatalf("rejected publication left durable state: %v", err)
	}
	if err := publishOriginManifest(ctx, directory, first, func(context.Context, bool) error { return nil }); err != nil {
		t.Fatal(err)
	}
	installed, previous, err := readOriginManifest(directory)
	if err != nil || len(installed.Routes) != 1 || installed.Routes[0] != original {
		t.Fatalf("initial candidate was not written exactly: %v", err)
	}
	if err := publishOriginManifest(ctx, directory, first, func(context.Context, bool) error { return unsafe }); err != nil {
		t.Fatalf("exact replay treated an installed manifest as an uninitialized one: %v", err)
	}

	added := original
	added.Token[0]++
	added.ReleaseID = ids.New(ids.KindDeployment)
	next := newNativeOriginPlan(added)
	next.Previous = previous
	next.PreviousRuntimeID = strings.Repeat("a", 64)
	next.Manifest = ingressexecution.PrivateOriginManifest{
		Generation: 2,
		Routes:     []ingressexecution.PrivateOriginRoute{original, added},
	}
	changedIncumbent := original
	changedIncumbent.Workload = netip.MustParseAddrPort("10.142.0.19:80")
	extra := changedIncumbent
	extra.Token[0] += 7
	for _, invalid := range []struct {
		name  string
		prior ingressexecution.PrivateEdgeObservation
		set   []ingressexecution.PrivateOriginRoute
	}{
		{"digest differs at same generation", ingressexecution.PrivateEdgeObservation{Generation: 1, Digest: "sha256:" + strings.Repeat("e", 64)}, next.Manifest.Routes},
		{"incumbent withdrawn", previous, []ingressexecution.PrivateOriginRoute{added}},
		{"incumbent rewritten", previous, []ingressexecution.PrivateOriginRoute{changedIncumbent, added}},
		{"uncaptured route added", previous, []ingressexecution.PrivateOriginRoute{original, added, extra}},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			attempt := next
			attempt.Previous, attempt.Manifest.Routes = invalid.prior, invalid.set
			if err := publishOriginManifest(ctx, directory, attempt, func(context.Context, bool) error { return unsafe }); err == nil {
				t.Fatal("accepted an unauthorized journal transition")
			}
			_, observed, err := readOriginManifest(directory)
			if err != nil || observed != previous {
				t.Fatalf("rejected publication changed the incumbent journal: %v", err)
			}
		})
	}
	if err := publishOriginManifest(ctx, directory, next, func(context.Context, bool) error { return unsafe }); err != nil {
		t.Fatal(err)
	}
	installed, observed, err := readOriginManifest(directory)
	if err != nil || observed.Generation != 2 || len(installed.Routes) != 2 || installed.Routes[0] != original ||
		installed.Routes[1] != added {
		t.Fatalf("additive publication did not retain both exact routes: %v", err)
	}
	if err := publishOriginManifest(ctx, directory, first, func(context.Context, bool) error { return nil }); err == nil {
		t.Fatal("obsolete job changed a superseding manifest")
	}
}

func TestPrivateOriginNativePeerMatchesStagedCertificate(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	origin := newNativeOriginPlan(ingressexecution.PrivateOriginRoute(privateOriginFixture()))
	ca, signer, _ := relayTestCA(t)
	cert := relayTestLeaf(t, ca, signer, origin.OriginName, x509.ExtKeyUsageServerAuth, 2)
	origin.OriginSPKI = sha256.Sum256(cert.Leaf.RawSubjectPublicKeyInfo)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	binding := PrivateOriginBinding{Listen: origin.OriginAddress, EdgeAddress: netip.MustParseAddr("10.90.1.3"),
		EdgeDNSName: "edge.example.test", EdgeSPKI: [32]byte{1}}
	raw, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string][]byte{
		"binding.json":   canonical,
		"origin.pem":     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}),
		"origin-key.pem": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
		"edge-roots.pem": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}),
	} {
		if err := os.WriteFile(filepath.Join(root, name), value, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	directory, err := (&Store{stateRoot: root}).open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer directory.close()
	peer := PrivateOriginPublicPeer{Address: origin.OriginAddress, DNSName: origin.OriginName, SPKI: origin.OriginSPKI}
	if err := checkOriginPublicPeer(directory, binding, peer); err != nil {
		t.Fatal(err)
	}
	wrongPin, wrongName := peer, peer
	wrongPin.SPKI[0] ^= 1
	wrongName.DNSName = "other.example.test"
	for _, invalid := range []PrivateOriginPublicPeer{wrongPin, wrongName} {
		if err := checkOriginPublicPeer(directory, binding, invalid); err == nil {
			t.Fatal("accepted a publication pinned to another certificate")
		}
	}
}

func TestPrivateOriginBootstrapNeutralJournalAndNativeAdoption(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	directory, err := (&Store{stateRoot: root}).open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.close()
	for _, invalid := range []string{`{"generation":0,"routes":null}`, `{"generation":0,"routes":[]} `} {
		if err := directory.replace(privateOriginManifestFile, []byte(invalid)); err != nil {
			t.Fatal(err)
		}
		if _, err := stagePrivateOriginBootstrap(ctx, directory, func(context.Context) error {
			t.Fatal("bootstrap tried to replace an existing invalid manifest")
			return nil
		}); err == nil {
			t.Fatal("bootstrap accepted noncanonical generation zero")
		}
		if _, err := OpenPrivateOriginJournal(directory.root); err == nil {
			t.Fatal("relay loaded a noncanonical neutral manifest")
		}
	}
	if err := directory.root.Remove(privateOriginManifestFile); err != nil {
		t.Fatal(err)
	}
	incumbent := errors.New("existing runtime")
	probe := func(context.Context) error { return incumbent }
	if _, err := stagePrivateOriginBootstrap(ctx, directory, probe); !errors.Is(err, incumbent) {
		t.Fatalf("bootstrap did not fence a runtime missing its journal: %v", err)
	}
	if _, found, err := directory.read(privateOriginManifestFile, maximumStateBytes); err != nil || found {
		t.Fatalf("bootstrap wrote a neutral manifest beside an existing runtime: %v", err)
	}
	if neutral, err := stagePrivateOriginBootstrap(ctx, directory, func(context.Context) error { return nil }); err != nil ||
		!neutral {
		t.Fatalf("neutral staging failed: %v", err)
	}
	if neutral, err := stagePrivateOriginBootstrap(ctx, directory, probe); err != nil || !neutral {
		t.Fatalf("resuming neutral bootstrap unexpectedly required runtime absence: %v", err)
	}
	journal, err := OpenPrivateOriginJournal(directory.root)
	if err != nil {
		t.Fatal(err)
	}
	route := ingressexecution.PrivateOriginRoute(privateOriginFixture())
	if _, found := journal.LookupPrivateOrigin(ctx, route.Token, route.Revision); found {
		t.Fatal("neutral journal supplied a workload")
	}
	plan := newNativeOriginPlan(route)
	if err := publishOriginManifest(ctx, directory, plan, func(_ context.Context, neutral bool) error {
		if !neutral {
			t.Fatal("native Apply treated the staged neutral journal as absent")
		}
		return incumbent
	}); !errors.Is(err, incumbent) {
		t.Fatalf("native Apply published without validating the exact bootstrap runtime: %v", err)
	}
	if manifest, observation, err := readOriginManifest(directory); err != nil || !isNeutralPrivateOrigin(manifest) ||
		observation != plan.Previous {
		t.Fatalf("rejected native adoption lost its neutral journal: %v", err)
	}
	if err := publishOriginManifest(ctx, directory, plan, func(context.Context, bool) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got, found := journal.LookupPrivateOrigin(ctx, route.Token, route.Revision); !found || got != route {
		t.Fatal("neutral relay did not adopt the first native publication")
	}
	if neutral, err := stagePrivateOriginBootstrap(ctx, directory, probe); err != nil || neutral {
		t.Fatalf("bootstrap attempted to reset an active journal: %v", err)
	}
}

func newNativeOriginPlan(route ingressexecution.PrivateOriginRoute) ingressexecution.PrivateOriginPlan {
	return ingressexecution.PrivateOriginPlan{
		HostID: ids.New(ids.KindHost), TaskID: ids.New(ids.KindTask), EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(ids.KindService), ReleaseID: route.ReleaseID,
		Added: route, Manifest: ingressexecution.PrivateOriginManifest{Generation: 1, Routes: []ingressexecution.PrivateOriginRoute{route}},
		OriginAddress: netip.MustParseAddrPort(
			"10.90.1.8:29081",
		), OriginName: "origin.example.test", OriginSPKI: [32]byte{1},
	}
}
