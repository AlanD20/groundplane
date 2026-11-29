package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func TestServiceMoveDispatchRequiresConfiguredOwner(t *testing.T) {
	serviceID := ids.New(ids.KindService)
	body := apiTypes.ServiceMoveRequest{
		DestinationHostID: ids.New(ids.KindHost), EdgeHostID: ids.New(ids.KindHost),
		SourceReleaseID: ids.New(ids.KindDeployment), After: []string{ids.New(ids.KindTask)},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	const key = "test-service-move-01"
	send := func(options Options) *httptest.ResponseRecorder {
		request := httptest.NewRequest(
			http.MethodPost,
			"/api/v1/services/"+serviceID+"/move",
			strings.NewReader(string(raw)),
		)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(idempotencyKeyHeader, key)
		response := httptest.NewRecorder()
		New(nil, nil, options).Mux.ServeHTTP(response, request)
		return response
	}
	if response := send(Options{}); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured Move dispatch returned %d: %s", response.Code, response.Body)
	}
	mover := &capturedServiceMove{}
	response := send(Options{ServiceMoves: mover})
	if response.Code != http.StatusAccepted || mover.serviceID != serviceID || mover.key != key ||
		mover.input.DestinationHostID != body.DestinationHostID || mover.input.EdgeHostID != body.EdgeHostID ||
		mover.input.SourceReleaseID != body.SourceReleaseID || !slices.Equal(mover.input.After, body.After) {
		t.Fatalf("Move dispatch changed the reviewed request: %d %s, %#v", response.Code, response.Body, mover)
	}
}

type capturedServiceMove struct {
	serviceID string
	input     releaseoperation.ServiceMoveInput
	key       string
}

func (m *capturedServiceMove) MoveService(_ context.Context, serviceID string, input releaseoperation.ServiceMoveInput,
	key string,
) (idempotencyrecord.IdempotencyResponse, error) {
	m.serviceID, m.input, m.key = serviceID, input, key
	return idempotencyrecord.IdempotencyResponse{
		Status: http.StatusAccepted, ContentKind: "application/json", Body: []byte(`{"task_id":"task_action"}`),
	}, nil
}
