package handlers

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AlanD20/groundplane/pkg/api"
)

type remoteHostRevealFixture struct {
	RemoteHostOperator
	remoteHostRegistrationOperator
	hostID, registrationID string
}

func (fixture *remoteHostRevealFixture) RevealRemoteHostRegistration(
	_ context.Context,
	hostID, registrationID string,
) (api.RemoteHostRegistration, error) {
	fixture.hostID, fixture.registrationID = hostID, registrationID
	return api.RemoteHostRegistration{
		RegistrationID: registrationID, InstallCommand: "fixture-command", Secret: "fixture-secret",
	}, nil
}

func TestRemoteHostRevealRegistrationReturnsExactUncachedDetails(t *testing.T) {
	fixture := &remoteHostRevealFixture{}
	server := New(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{RemoteHosts: fixture})
	const hostID = "host_01J00000000000000000000000"
	const registrationID = "01J00000000000000000000001"
	request := httptest.NewRequest(http.MethodPost,
		"/api/v1/remote-hosts/"+hostID+"/registration/reveal?registration_id="+registrationID, nil)
	response := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("reveal status = %d, Cache-Control = %q", response.Code, response.Header().Get("Cache-Control"))
	}
	var result api.RemoteHostRegistration
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode reveal response: %v", err)
	}
	if fixture.hostID != hostID || fixture.registrationID != registrationID ||
		result.RegistrationID != registrationID || result.InstallCommand != "fixture-command" ||
		result.Secret != "fixture-secret" {
		t.Fatal("reveal did not forward or return the exact registration")
	}
}
