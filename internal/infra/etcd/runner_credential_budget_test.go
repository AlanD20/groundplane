package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runnercredential"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runners"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestRegistryCredentialRetainsWidePreviewAuthorityWhenReplacingExpiredToken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, repository, tenantID, projectID := newRunnerRepositoryFixture(t)
	desired := runnerTestDesired(905, runners.RunnerOwnerProject, projectID, tenantID)
	fixture, err := prepareRunnerCreationFixture(
		t,
		repository,
		runnerTestAllocationConfig(),
		desired,
		906,
		"preview-registry",
	)
	if err != nil {
		t.Fatal(err)
	}
	record := fixture.source.Runner()
	record.ProvisioningState = runners.RunnerProvisioningReady
	record.ContainerID = strings.Repeat("a", 64)
	record.Software = buildversion.ContainerIdentity{
		Image: record.Desired.ImageRef, ConfigDigest: "sha256:" + strings.Repeat("b", 64),
	}
	store := &measuredCredentialStore{memoryTaskStore: newMemoryTaskStore()}
	desiredKey, lifecycleKey := runners.RunnerKey(desired.ID), runners.RunnerLifecycleKey(desired.ID)
	desiredValue, err := runners.EncodeRunnerDesiredRecord(record.Desired)
	if err != nil {
		t.Fatal(err)
	}
	lifecycleValue, err := runners.EncodeRunnerLifecycleRecord(record.RunnerLifecycleRecord)
	if err != nil {
		t.Fatal(err)
	}
	seedTaskRepositoryValue(t, store.memoryTaskStore, desiredKey, desiredValue)
	seedTaskRepositoryValue(t, store.memoryTaskStore, lifecycleKey, lifecycleValue)
	authority := []keyvalue.Condition{
		{Key: desiredKey, ModRevision: 1},
		{Key: lifecycleKey, ModRevision: 2},
		{Key: deletions.TombstoneKey(string(deletions.DeletionTargetRunner), desired.ID)},
		{Key: "/v1/preview-script-owners/" + projectID + "/", Prefix: true},
	}
	// The wide authority includes ordinary runner, Git App, project, policy,
	// lifecycle and exact native target facts. Use long representative paths
	// to exercise the real size measurement without a second target adapter.
	for i := len(authority); i < 45; i++ {
		key := fmt.Sprintf("/v1/preview-test/%s/%s/%s/%02d", tenantID, projectID, desired.ID, i)
		seedTaskRepositoryValue(t, store.memoryTaskStore, key, []byte("captured"))
		authority = append(authority, keyvalue.Condition{Key: key, ModRevision: store.currentRevision()})
	}
	now := time.Now().UTC()
	requestID := ids.New(ids.KindOperation)
	expiredKey := seedExpiredRunnerTokens(t, store.memoryTaskStore, record, requestID, now)
	credentials, err := runnercredential.New(store)
	if err != nil {
		t.Fatal(err)
	}
	input := runnercredential.IssueRequest{
		Digest: sha256.Sum256([]byte("replacement registry credential")), RunnerID: desired.ID,
		RequestID: requestID, RunnerEpoch: record.RuntimeEpoch, ExpiresAt: now.Add(15 * time.Minute), Authority: authority,
	}
	prefix := authority[3].Key
	seedTaskRepositoryValue(t, store.memoryTaskStore, prefix+"new-script", []byte("raced"))
	if _, err := credentials.Issue(ctx, input); !isCredentialBudgetConflict(err) {
		t.Fatalf("issue after script owner appeared: %v", err)
	}
	if read, err := store.Get(ctx, expiredKey); err != nil || read.Entry == nil {
		t.Fatalf("rejected issuance pruned the old token: %v", err)
	}
	_, err = store.memoryTaskStore.Transact(ctx, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationDelete, Key: prefix + "new-script"},
	})
	if err != nil {
		t.Fatal(err)
	}
	binding, err := credentials.Issue(ctx, input)
	if err != nil || binding.RequestID != requestID || !binding.ActiveAt(now) {
		t.Fatalf("issue with wide authority: %#v, %v", binding, err)
	}
	if read, err := store.Get(ctx, expiredKey); err != nil || read.Entry != nil {
		t.Fatalf("same-request expired token survived replacement: %v", err)
	}
	retained, err := credentials.ReadRunnerCredential(ctx, input.Digest)
	if err != nil || retained != binding {
		t.Fatalf("read authenticated registry credential: %#v, %v", retained, err)
	}
	t.Logf("wide Preview registry issuance with full expired roster: %+v", store.budget)
}

func isCredentialBudgetConflict(err error) bool {
	kind, known := errs.KindOf(err)
	return known && kind == errs.KindStateConflict
}

func seedExpiredRunnerTokens(
	t *testing.T,
	store *memoryTaskStore,
	runner runners.RunnerRecord,
	lastRequestID string,
	now time.Time,
) string {
	t.Helper()
	const digestPrefix = "/v1/runner-credentials/by-digest/"
	digests := make([]string, 32)
	for i := range digests {
		digest := sha256.Sum256([]byte(fmt.Sprintf("expired scoped credential %d", i)))
		digests[i] = hex.EncodeToString(digest[:])
		requestID := ids.New(ids.KindOperation)
		if i == len(digests)-1 {
			requestID = lastRequestID
		}
		record, err := recordcodec.Encode("runner_credential", map[string]any{
			"digest": digests[i], "runner_id": runner.RunnerID, "request_id": requestID,
			"runner_epoch": runner.RuntimeEpoch, "expires_at": now.Add(-time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		seedTaskRepositoryValue(t, store, digestPrefix+digests[i], record)
	}
	index, err := recordcodec.Encode("runner_credential_set", map[string]any{
		"runner_id": runner.RunnerID, "digests": digests,
	})
	if err != nil {
		t.Fatal(err)
	}
	seedTaskRepositoryValue(t, store, "/v1/runner-credentials/by-runner/"+runner.RunnerID, index)
	return digestPrefix + digests[len(digests)-1]
}

type measuredCredentialStore struct {
	*memoryTaskStore
	budget keyvalue.TransactionBudget
}

func (store *measuredCredentialStore) Transact(
	ctx context.Context,
	conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	budget, err := store.MeasureTransaction(ctx, conditions, mutations)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	if !budget.Fits() {
		return keyvalue.TransactionResult{}, errs.New(
			errs.KindValidationFailed,
			"credential transaction exceeded store budget",
		)
	}
	store.budget = budget
	return store.memoryTaskStore.Transact(ctx, conditions, mutations)
}
