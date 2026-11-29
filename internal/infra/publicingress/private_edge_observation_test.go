package publicingress

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestNeutralPrivateEdgeCanAdoptFirstNativePublication(t *testing.T) {
	root, staged := privateEdgeWriterFixture(t)
	activation, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer activation.Close()
	if err := os.WriteFile(filepath.Join(root, privateEdgeManifestFile), []byte(neutralPrivateEdgeManifest), 0o600); err != nil {
		t.Fatal(err)
	}
	directory, err := (&Store{stateRoot: root}).open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	observation, observeErr := observePrivateEdgeManifest(directory)
	binding, certificate, trust, policyErr := loadPrivateEdgePolicy(directory)
	directory.close()
	if observeErr != nil || policyErr != nil || observation != (ingressexecution.PrivateEdgeObservation{}) {
		t.Fatalf("neutral relay should report no publication, got %v, %v, %v", observation, observeErr, policyErr)
	}
	journal := &privateEdgeJournal{directory: &stateDirectory{root: activation}, egress: binding.Egress,
		certificate: certificate, trust: trust}
	if neutral := journal.snapshot(); neutral == nil || len(neutral.bindings) != 0 {
		t.Fatal("bootstrap state did not start with closed routing")
	}
	if err := PublishPrivateEdgeManifest(t.Context(), root, 0, staged); err != nil {
		t.Fatal(err)
	}
	published := journal.snapshot()
	if published == nil || len(published.bindings) != 1 {
		t.Fatal("running relay did not adopt the first native publication")
	}
	stamp, err := staged.Observation()
	if err != nil || journal.snapshotAt(stamp) != published {
		t.Fatal("the retained publication did not match its current journal")
	}
	if err := os.Rename(filepath.Join(root, privateEdgeManifestFile), filepath.Join(root, "previous.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, privateEdgeManifestFile), []byte(neutralPrivateEdgeManifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if journal.snapshot() != published {
		t.Fatal("bootstrap state replaced the live native publication")
	}
	if journal.snapshotAt(stamp) != nil {
		t.Fatal("stale in-memory publication authorized a drain despite the replaced journal")
	}
}

func TestRestoredCaddyCanReportDurableStagedManifest(t *testing.T) {
	root, staged := privateEdgeWriterFixture(t)
	candidate := staged.Publications[0].Capture
	predecessor := candidate
	predecessor.Revision--
	predecessor.Digest = "sha256:" + strings.Repeat("3", 64)
	plan := ingressexecution.Plan{
		Revision: candidate.Revision, Digest: candidate.Digest, Predecessor: &predecessor,
		PrivateEdge: &ingressexecution.PrivateEdgeUpdate{Manifest: staged},
	}
	read := func() ingressexecution.PrivateEdgeObservation {
		t.Helper()
		directory, err := (&Store{stateRoot: root}).open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer directory.close()
		observed, err := observePrivateEdgeManifest(directory)
		if err != nil {
			t.Fatal(err)
		}
		return observed
	}
	restored := ingressexecution.Report{Result: ingressexecution.Restored, Receipt: &predecessor}
	if err := restored.ValidateFor(plan); err == nil {
		t.Fatal("an unwitnessed manifest could settle private ingress")
	}
	missing := read()
	restored.PrivateEdge = &missing
	if missing.Generation != 0 || missing.Digest != "" || restored.ValidateFor(plan) != nil {
		t.Fatal("verified absence should permit restoring the incumbent before staging")
	}
	applied := ingressexecution.Report{
		Result:      ingressexecution.Applied,
		Receipt:     &candidate,
		PrivateEdge: &missing,
	}
	if applied.ValidateFor(plan) == nil {
		t.Fatal("an absent manifest could settle candidate activation")
	}
	if err := PublishPrivateEdgeManifest(t.Context(), root, 0, staged); err != nil {
		t.Fatal(err)
	}
	observed := read()
	expected, err := staged.Observation()
	if err != nil || observed != expected {
		t.Fatalf("staged journal differs from the sealed update: %v", err)
	}
	restored.PrivateEdge, applied.PrivateEdge = &observed, &observed
	if restored.ValidateFor(plan) != nil || applied.ValidateFor(plan) != nil {
		t.Fatal("staging must be reportable whether Caddy activated or restored the route")
	}
	forged := observed
	forged.Digest = predecessor.Digest
	applied.PrivateEdge = &forged
	if applied.ValidateFor(plan) == nil {
		t.Fatal("a different manifest digest could settle the same generation")
	}
	changed := staged
	changed.Generation++
	if err := PublishPrivateEdgeManifest(t.Context(), root, 1, changed); err != nil {
		t.Fatal(err)
	}
	unrelated := read()
	restored.PrivateEdge = &unrelated
	if restored.ValidateFor(plan) == nil {
		t.Fatal("an unrelated generation could settle the captured restore")
	}
	file := filepath.Join(root, privateEdgeManifestFile)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	directory, err := (&Store{stateRoot: root}).open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer directory.close()
	if _, err := observePrivateEdgeManifest(directory); err == nil {
		t.Fatal("noncanonical journal bytes could attest a manifest")
	}
}
