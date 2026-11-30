package gitpreviewoperator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/netip"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/common/ids"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPreviewPolicyReviewApplyAndDisableShareExactAuthority(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := &previewPolicyStore{revision: 1, records: make(map[string]keyvalue.KeyValue)}
	tenant, project := ids.New(ids.KindTenant), ids.New(ids.KindProject)
	tenantRaw, err := hierarchy.EncodeTenant(hierarchy.TenantRecord{ID: tenant, Slug: "tenant", Name: "Tenant"})
	if err != nil {
		t.Fatal(err)
	}
	projectRaw, err := hierarchy.EncodeProject(hierarchy.ProjectRecord{
		ID: project, TenantID: tenant, Kind: hierarchy.ProjectKindTenant, Slug: "app", Name: "Application",
	})
	if err != nil {
		t.Fatal(err)
	}
	store.seed(hierarchy.TenantKey(tenant), tenantRaw)
	store.seed(hierarchy.ProjectKey(project), projectRaw)
	store.seed(testRunnerAuthorityKey, []byte("first registration"))
	identity, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	cipher := previewPolicyCipher{identity}
	connections, err := githubconnection.NewRepository(store, cipher)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := connections.Create(ctx, githubconnection.CreateInput{
		Scope: githubconnection.Scope{Kind: ids.KindProject, ID: project}, Name: "App",
		AppID: 1, InstallationID: 2, CreatedAt: time.Now().UTC(), PrivateKeyPEM: []byte("fixture"),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	environmentRoot := netip.MustParsePrefix("10.0.0.0/8")
	operator, err := New(store, connections, replay, coordinator, environmentRoot, previewPolicyAuthority{store})
	if err != nil {
		t.Fatal(err)
	}
	draft := api.ProjectPreviewPolicyDraft{
		ProjectPreviewPolicyRules: api.ProjectPreviewPolicyRules{
			ConnectionScopeKind: "project", ConnectionID: connection.Record.ID, RepositoryID: 3,
			BaseRef: "main", HostnameSuffix: " Preview.Example.COM ", CIDRPool: "10.25.0.10/24", Quota: 2,
			WorkflowID: 4, WorkflowRef: "trusted/build", WorkflowCommit: strings.Repeat("b", 40),
			Dockerfile: "Dockerfile", BuildContext: ".", RunnerLabel: "scoped-build",
		},
		Preset: &api.ProjectPreviewPreset{Image: "example.com/preview/base@sha256:" + strings.Repeat("a", 64),
			Port: 8080, HealthPath: "/ready", CPUMillicore: 250, MemoryMiB: 128},
	}
	writes := store.revision
	review, err := operator.ReviewProjectPreviewPolicy(ctx, project, 0, draft)
	if err != nil || store.revision != writes || review.Policy.HostnameSuffix != "preview.example.com" ||
		review.Policy.CIDRPool != "10.25.0.0/24" || review.Policy.PresetID == "" {
		t.Fatalf("Review did not remain read-only and canonical: %+v, %v", review.Policy, err)
	}
	input := api.ProjectPreviewPolicyApply{Policy: review.Policy.Draft(), ReviewID: review.ReviewID}
	store.seed(testRunnerAuthorityKey, []byte("replacement registration"))
	afterRotation := store.revision
	if _, err := operator.ApplyProjectPreviewPolicy(ctx, project, 0, input, "preview-apply-replay-0001"); err == nil ||
		store.revision != afterRotation {
		t.Fatal("Review survived a changed Runner authority or partially applied")
	}
	review, err = operator.ReviewProjectPreviewPolicy(ctx, project, 0, draft)
	if err != nil {
		t.Fatal(err)
	}
	input = api.ProjectPreviewPolicyApply{Policy: review.Policy.Draft(), ReviewID: review.ReviewID}
	tampered := input
	tampered.Policy.WorkflowCommit = strings.Repeat("c", 40)
	if _, err := operator.ApplyProjectPreviewPolicy(ctx, project, 0, tampered, "preview-apply-replay-0001"); err == nil {
		t.Fatal("changed workflow commit applied with prior Review")
	}
	tampered = input
	newPreset := *input.Policy.Preset
	newPreset.HealthPath = "/changed"
	tampered.Policy.Preset = &newPreset
	if _, err := operator.ApplyProjectPreviewPolicy(ctx, project, 0, tampered, "preview-apply-replay-0001"); err == nil {
		t.Fatal("changed preset applied under its previous content ID")
	}
	store.seed("/v1/test/unrelated", []byte("changed after review"))
	applied, err := operator.ApplyProjectPreviewPolicy(ctx, project, 0, input, "preview-apply-replay-0001")
	if err != nil {
		t.Fatal(err)
	}
	var accepted api.ProjectPreviewPolicyState
	if err := json.Unmarshal(applied.Body, &accepted); err != nil || accepted.Revision != store.revision {
		t.Fatalf("Apply returned the wrong committed revision: %+v %v", accepted, err)
	}
	existing, err := operator.ProjectPreviewPolicy(ctx, project)
	if err != nil || existing.Policy == nil || !bytes.Equal(applied.Body, mustPolicyJSON(t, existing)) {
		t.Fatalf("saved policy differs from acceptance: %+v %v", existing, err)
	}
	template, err := operator.presets.Lookup(ctx, tenant, project, review.Policy.PresetID, 0)
	if err != nil || template.Condition.ModRevision != accepted.Revision {
		t.Fatalf("preset and policy were not published together: %+v, %v", template, err)
	}
	ordinaryEnvironment := ids.New(ids.KindEnvironment)
	if _, err := operator.pools.GuardOrdinaryEnvironmentPool(ctx, ordinaryEnvironment, "10.25.0.0/28", 0); err == nil {
		t.Fatal("the policy did not reserve its dedicated CIDR")
	}
	disabled, err := operator.DisableProjectPreviewPolicy(ctx, project, accepted.Revision, "preview-disable-replay-001")
	if err != nil || string(disabled.Body) != `{"revision":0}` {
		t.Fatalf("Disable did not withdraw the policy: %s, %v", disabled.Body, err)
	}
	if _, err := operator.pools.GuardOrdinaryEnvironmentPool(ctx, ordinaryEnvironment, "10.25.0.0/28", 0); err != nil {
		t.Fatalf("Disable retained an unleased CIDR: %v", err)
	}
	replayed, err := operator.ApplyProjectPreviewPolicy(ctx, project, 0, input, "preview-apply-replay-0001")
	if err != nil || !bytes.Equal(replayed.Body, applied.Body) {
		t.Fatalf("Replay changed the original accepted state: %s, %v", replayed.Body, err)
	}
}

func mustPolicyJSON(t *testing.T, state api.ProjectPreviewPolicyState) []byte {
	t.Helper()
	body, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

const testRunnerAuthorityKey = "/v1/test/runner-authority"

type previewPolicyAuthority struct{ store *previewPolicyStore }

func (authority previewPolicyAuthority) VerifyPreviewPolicy(
	_ context.Context,
	_ policy.Policy,
) ([]keyvalue.Condition, error) {
	return []keyvalue.Condition{{
		Key: testRunnerAuthorityKey, ModRevision: authority.store.records[testRunnerAuthorityKey].ModRevision,
	}}, nil
}

type previewPolicyCipher struct{ identity *age.X25519Identity }

func (cipher previewPolicyCipher) Seal(_ context.Context, raw []byte) ([]byte, error) {
	var sealed bytes.Buffer
	w, err := age.Encrypt(&sealed, cipher.identity.Recipient())
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(raw); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return sealed.Bytes(), nil
}

func (cipher previewPolicyCipher) Open(_ context.Context, raw []byte) ([]byte, error) {
	reader, err := age.Decrypt(bytes.NewReader(raw), cipher.identity)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}

type previewPolicyStore struct {
	keyvalue.Store
	records  map[string]keyvalue.KeyValue
	revision int64
}

func (store *previewPolicyStore) seed(key string, raw []byte) {
	store.revision++
	store.records[key] = keyvalue.KeyValue{Key: key, Value: bytes.Clone(raw), ModRevision: store.revision}
}

func (store *previewPolicyStore) get(key string) *keyvalue.KeyValue {
	value, found := store.records[key]
	if !found {
		return nil
	}
	value.Value = bytes.Clone(value.Value)
	return &value
}

func (store *previewPolicyStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	return &keyvalue.GetResult{
		Entry:        store.get(key),
		ReadRevision: store.revision,
	}, nil
}

func (store *previewPolicyStore) GetMany(
	_ context.Context,
	req keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if req.Revision != 0 && req.Revision != store.revision {
		return nil, errs.New(errs.KindInternal, "fixture supports only the current snapshot")
	}
	rows := make([]*keyvalue.KeyValue, len(req.Keys))
	for index, key := range req.Keys {
		rows[index] = store.get(key)
	}
	return &keyvalue.GetManyResult{Values: rows, ReadRevision: store.revision, ResponseRevision: store.revision}, nil
}

func (store *previewPolicyStore) Transact(_ context.Context, guards []keyvalue.Condition,
	writes []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	failure := false
	rows := make([]*keyvalue.KeyValue, len(guards))
	for i, guard := range guards {
		rows[i] = store.get(guard.Key)
		failure = failure || guard.Prefix || keyvalue.RevisionOf(rows[i]) != guard.ModRevision
	}
	if failure {
		return keyvalue.TransactionResult{Revision: store.revision, FailureReads: rows}, nil
	}
	store.revision++
	for _, mutation := range writes {
		if mutation.Type == keyvalue.MutationDelete {
			delete(store.records, mutation.Key)
		} else {
			store.records[mutation.Key] = keyvalue.KeyValue{
				Key: mutation.Key, Value: bytes.Clone(mutation.Value), ModRevision: store.revision,
			}
		}
	}
	return keyvalue.TransactionResult{Revision: store.revision, Succeeded: true}, nil
}
