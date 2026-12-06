package dnsresolver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/platformcomponents"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// An enabled resolver publishes a native acceptance receipt through the real
// Platform mutation and queue boundaries, then preserves that receipt on replay.
func TestEnabledPlatformResolverConfigPublishesAndReplaysAcceptedTask(t *testing.T) {
	ctx := t.Context()
	records, err := platformcomponents.DefaultPlatformComponents(false)
	if err != nil {
		t.Fatal(err)
	}
	record := records[0]
	if !record.Desired.Enabled {
		t.Fatal("enabled resolver fixture is required")
	}
	store := &platformConfigTestStore{revision: 1, records: make(map[string]keyvalue.KeyValue)}
	componentRepository, err := etcd.NewComponentRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := componentRepository.CreatePlatformComponent(ctx, record); err != nil {
		t.Fatal(err)
	}
	protector, err := secretvalue.NewProtector(platformConfigTestCipher{}, platformConfigTestCipher{})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	payloadRepository, err := acceptedactions.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := acceptedaction.NewPayloads(payloadRepository, protector)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	submitter, err := acceptedaction.NewSubmitter(payloads, queue, replay, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	service := &PlatformMutationService{
		components: componentRepository, submitter: submitter, idempotency: replay,
		coordinator: coordinator, now: time.Now,
	}

	upstreamAuto, tailnetDelegation := true, true
	upstreamResolvers := []string{}
	forwarders := []apiTypes.ComponentDNSForwarder{}
	template := testCorefileTemplate
	request := apiTypes.ComponentConfigMutationRequest{Config: apiTypes.ComponentConfigMutationInput{
		CoreDNS: &apiTypes.CoreDNSComponentConfigMutationInput{
			CorefileTemplate: &template, UpstreamAuto: &upstreamAuto, UpstreamResolvers: &upstreamResolvers,
			Forwarders: &forwarders, TailnetDelegation: &tailnetDelegation,
		},
	}}
	const requestKey = "platform-resolver-config-acceptance"
	response, err := service.ReplacePlatformComponentConfig(ctx, record.Desired.ID, request, requestKey)
	if err != nil || response.Status != http.StatusAccepted {
		t.Fatalf("Platform config acceptance status = %d, error = %v", response.Status, err)
	}
	var accepted apiTypes.TaskAccepted
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	task, _, err := queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil || task.Task.TargetID != record.Desired.ID || task.Task.Action != workexecution.ActionUpdate ||
		task.Task.Scope != (workexecution.Scope{}) || !task.Task.PendingPreparation() {
		t.Fatalf("accepted resolver Task was not published with Platform authority: %v", err)
	}

	_, err = service.ReplacePlatformComponentConfig(ctx, record.Desired.ID, request, requestKey)
	if kind, _ := errs.KindOf(err); kind != errs.KindIdempotencyInProgress {
		t.Fatalf("active request replay = %v, want original Task still active", err)
	}

	locator := idempotency.IdempotencyLocator{
		ScopeKind: idempotency.IdempotencyScopePlatform, ScopeID: "-", Method: http.MethodPut,
		Route: platformComponentConfigRoute, Key: requestKey,
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(locator)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := replay.Read(ctx, locator)
	if err != nil || evidence == nil {
		t.Fatalf("read durable resolver receipt: %v", err)
	}
	marker, err := evidence.Marker()
	if err != nil {
		t.Fatal(err)
	}
	// Settlement is outside this fixture. Advance the recorded receipt through
	// the same codec, retaining the exact original Task and response.
	marker.State = idempotency.IdempotencyMarkerCompleted
	marker.UpdatedAt = marker.CreatedAt.Add(time.Second)
	marker.TerminalAt = marker.UpdatedAt
	marker.RetainUntil = marker.TerminalAt.Add(idempotency.MarkerRetention)
	encoded, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: markerKey, Value: encoded,
	}}); err != nil {
		t.Fatal(err)
	}
	revision := store.revision
	replayed, err := service.ReplacePlatformComponentConfig(ctx, record.Desired.ID, request, requestKey)
	if err != nil || replayed.Status != response.Status || !bytes.Equal(replayed.Body, response.Body) ||
		store.revision != revision {
		t.Fatalf("settled resolver request did not replay the exact accepted result: %v", err)
	}
	tailnetDelegation = false
	_, err = service.ReplacePlatformComponentConfig(ctx, record.Desired.ID, request, requestKey)
	if kind, _ := errs.KindOf(err); kind != errs.KindIdempotencyMismatch || store.revision != revision {
		t.Fatalf("changed resolver request reused idempotency key: %v", err)
	}
}

type platformConfigTestStore struct {
	keyvalue.Store
	revision int64
	records  map[string]keyvalue.KeyValue
}

func (store *platformConfigTestStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	result := &keyvalue.GetResult{ReadRevision: store.revision}
	if row, found := store.records[key]; found {
		row.Value = bytes.Clone(row.Value)
		result.Entry = &row
	}
	return result, nil
}

func (store *platformConfigTestStore) GetMany(ctx context.Context, request keyvalue.GetManyRequest) (
	*keyvalue.GetManyResult, error,
) {
	result := &keyvalue.GetManyResult{
		ReadRevision: store.revision, ResponseRevision: store.revision,
		Values: make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		row, err := store.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		result.Values[index] = row.Entry
	}
	return result, nil
}

func (store *platformConfigTestStore) MeasureTransaction(_ context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionBudget, error) {
	return keyvalue.TransactionBudget{Operations: len(conditions) + len(mutations)}, nil
}

func (store *platformConfigTestStore) Transact(_ context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	for _, condition := range conditions {
		if condition.Prefix {
			for key := range store.records {
				if strings.HasPrefix(key, condition.Key) {
					return keyvalue.TransactionResult{Revision: store.revision}, nil
				}
			}
		}
		if store.records[condition.Key].ModRevision != condition.ModRevision {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	store.revision++
	for _, mutation := range mutations {
		if mutation.Type == keyvalue.MutationDelete {
			delete(store.records, mutation.Key)
			continue
		}
		store.records[mutation.Key] = keyvalue.KeyValue{
			Key: mutation.Key, Value: bytes.Clone(mutation.Value), ModRevision: store.revision,
			Version: store.records[mutation.Key].Version + 1,
		}
	}
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}

type platformConfigTestCipher struct{}

func (platformConfigTestCipher) Seal(_ context.Context, plaintext []byte) ([]byte, error) {
	return append([]byte("sealed:"), plaintext...), nil
}

func (platformConfigTestCipher) Open(_ context.Context, ciphertext []byte) ([]byte, error) {
	plaintext, found := bytes.CutPrefix(ciphertext, []byte("sealed:"))
	if !found {
		return nil, errs.New(errs.KindInternal, "test envelope is invalid")
	}
	return bytes.Clone(plaintext), nil
}
