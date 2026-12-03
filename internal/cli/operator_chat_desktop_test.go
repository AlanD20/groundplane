package cli

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestChatDesktopRejectsUntrustedOrInvalidHandoffBeforeOAuth(t *testing.T) {
	fixture := &desktopSignInFixture{checkErr: errors.New("expired handoff")}
	desktop := testChatDesktop(t, fixture)
	code := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	for _, invalid := range []struct {
		name string
		edit func(*http.Request)
		want int
	}{
		{"wrong host", func(r *http.Request) { r.Host = "outside.test:14557" }, http.StatusBadRequest},
		{"non-loopback", func(r *http.Request) { r.RemoteAddr = "192.0.2.1:11557" }, http.StatusBadRequest},
		{"wrong origin", func(r *http.Request) { r.Header.Set("Origin", "https://outside.test") }, http.StatusForbidden},
		{"absent origin", func(r *http.Request) { r.Header.Del("Origin") }, http.StatusForbidden},
		{"extra origin", func(r *http.Request) { r.Header.Add("Origin", chatDesktopOrigin) }, http.StatusForbidden},
		{"wrong media", func(r *http.Request) { r.Header.Set("Content-Type", "application/json") }, http.StatusBadRequest},
		{"query code", func(r *http.Request) { r.URL.RawQuery = "code=" + code }, http.StatusBadRequest},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			request := desktopHandoffRequest(code)
			invalid.edit(request)
			response := serveDesktopRequest(desktop, request)
			if response.Code != invalid.want || response.Header().Get("Location") != "" || fixture.checked != "" {
				t.Fatalf("invalid request reached the provider flow: %d %#v", response.Code, response.Header())
			}
		})
	}
	for _, body := range []string{"code=invalid", "code=" + code + "&code=" + code, "code=" + strings.Repeat("x", 256)} {
		request := desktopRequest(http.MethodPost, "/connect", body)
		request.Header.Set("Origin", chatDesktopOrigin)
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if response := serveDesktopRequest(desktop, request); response.Code != http.StatusBadRequest ||
			fixture.checked != "" {
			t.Fatalf("invalid body reached the Controller or provider: %d", response.Code)
		}
	}
	response := serveDesktopRequest(desktop, desktopHandoffRequest(code))
	if response.Code != http.StatusForbidden || response.Header().Get("Location") != "" ||
		fixture.checked != code || strings.Contains(response.Body.String(), code) {
		t.Fatal("an unavailable Controller handoff was forwarded to OpenAI or reflected")
	}
}

func TestChatDesktopCompletesExactCallbackAndOnlyPublishesBrowserResult(t *testing.T) {
	fixture := &desktopSignInFixture{}
	desktop := testChatDesktop(t, fixture)
	code := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	page := serveDesktopRequest(desktop, desktopRequest(http.MethodGet, "/connect", ""))
	if page.Code != http.StatusOK || strings.Contains(page.Body.String(), code) ||
		page.Header().Get("Cache-Control") != "no-store" || page.Header().Get("Referrer-Policy") != "no-referrer" ||
		page.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("the local connection page reflected a secret or lacked its security headers")
	}
	response := serveDesktopRequest(desktop, desktopHandoffRequest(code))
	authorization := desktopAuthorization(t, response)
	if authorization.Host != "auth.openai.com" ||
		authorization.Scheme != "https" || fixture.checked != code ||
		strings.Contains(response.Body.String(), code) ||
		authorization.Query().Get("redirect_uri") != chatDesktopOrigin+operatorchatlink.CallbackPath {
		t.Fatal("checked handoff did not authorize navigation to the fixed provider")
	}
	if second := serveDesktopRequest(desktop, desktopHandoffRequest(code)); second.Code != http.StatusConflict ||
		fixture.checks != 1 {
		t.Fatal("an in-flight attempt started a second Controller handoff")
	}
	bad := serveDesktopRequest(
		desktop,
		desktopRequest(http.MethodGet, operatorchatlink.CallbackPath+"?state="+code, ""),
	)
	if bad.Code != http.StatusBadRequest || fixture.completed != "" {
		t.Fatal("the foreign OAuth state reached token exchange")
	}
	callback := url.Values{"state": {authorization.Query().Get("state")}, "code": {"private-oauth-code"}}
	target := operatorchatlink.CallbackPath + "?" + callback.Encode()
	returned := serveDesktopRequest(desktop, desktopRequest(http.MethodGet, target, ""))
	if returned.Code != http.StatusSeeOther || returned.Header().Get("Location") != "/result" ||
		returned.Body.Len() != 0 {
		t.Fatal("callback retained the OAuth parameters in the browser result")
	}
	desktop.workers.Wait()
	if fixture.completed != callback.Get("code") || fixture.transfer.Code != code ||
		fixture.transfer.Model != "example-model" ||
		fixture.transfer.Credentials.AccessToken != "private-access-token" {
		t.Fatalf(
			"callback or handoff differed from the checked transaction: exchanged=%t",
			fixture.completed == callback.Get("code"),
		)
	}
	if duplicate := serveDesktopRequest(desktop, desktopRequest(http.MethodGet, target, "")); duplicate.Code != http.StatusBadRequest {
		t.Fatal("the same OAuth callback was accepted twice")
	}
	if anonymous := serveDesktopRequest(desktop, desktopRequest(http.MethodGet, "/result", "")); anonymous.Code != http.StatusNotFound {
		t.Fatal("the result was exposed without the browser receipt")
	}
	cookies := returned.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].Path != "/result" ||
		cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatal("the result receipt did not stay confined to its local browser")
	}
	request := desktopRequest(http.MethodGet, "/result", "")
	request.AddCookie(cookies[0])
	result := serveDesktopRequest(desktop, request)
	body := result.Body.String()
	if result.Code != http.StatusOK || result.Header().Get("Referrer-Policy") != "no-referrer" ||
		!strings.Contains(
			body,
			"ChatGPT connected",
		) || !strings.Contains(body, desktop.origin+"/#ai-chat") || strings.Contains(body, code) ||
		strings.Contains(body, fixture.completed) || strings.Contains(body, fixture.transfer.Credentials.AccessToken) {
		t.Fatal("the browser result did not report success safely")
	}
}

func TestChatDesktopFreshHandoffReplacesAbandonedAuthorization(t *testing.T) {
	fixture := &desktopSignInFixture{completeGate: make(chan struct{})}
	desktop := testChatDesktop(t, fixture)
	code := func(seed byte) string {
		return base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat(string(seed), 32)))
	}
	first := desktopAuthorization(t, serveDesktopRequest(desktop, desktopHandoffRequest(code('a'))))
	fixture.checkErr = errors.New("invalid handoff")
	if invalid := serveDesktopRequest(desktop, desktopHandoffRequest(code('b'))); invalid.Code != http.StatusForbidden {
		t.Fatal("an invalid handoff displaced an active authorization")
	}
	providerCallback := func(authorization *url.URL, code string) *http.Request {
		return desktopRequest(http.MethodGet, operatorchatlink.CallbackPath+"?"+url.Values{
			"state": {authorization.Query().Get("state")}, "code": {code},
		}.Encode(), "")
	}
	fixture.checkErr = nil
	second := desktopAuthorization(t, serveDesktopRequest(desktop, desktopHandoffRequest(code('c'))))
	if stale := serveDesktopRequest(desktop, providerCallback(first, "old-code")); stale.Code != http.StatusBadRequest {
		t.Fatal("the replaced browser authorization still accepted its callback")
	}
	received := serveDesktopRequest(desktop, providerCallback(second, "new-code"))
	if received.Code != http.StatusSeeOther {
		t.Fatal("the current browser authorization rejected its callback")
	}
	if busy := serveDesktopRequest(desktop, desktopHandoffRequest(code('d'))); busy.Code != http.StatusConflict ||
		fixture.checks != 3 {
		t.Fatal("a new handoff displaced the active credential transfer")
	}
	close(fixture.completeGate)
	desktop.workers.Wait()
	if fixture.completed != "new-code" || fixture.transfer.Code != code('c') {
		t.Fatal("the abandoned flow changed the exact credential transfer")
	}
}

func TestChatDesktopReportsControllerFailureWithoutReflectingTransfer(t *testing.T) {
	fixture := &desktopSignInFixture{transferErr: errors.New("private transfer failure")}
	desktop := testChatDesktop(t, fixture)
	code := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	authorization := desktopAuthorization(t, serveDesktopRequest(desktop, desktopHandoffRequest(code)))
	callback := url.Values{"state": {authorization.Query().Get("state")}, "code": {"private-oauth-code"}}
	returned := serveDesktopRequest(
		desktop,
		desktopRequest(http.MethodGet, operatorchatlink.CallbackPath+"?"+callback.Encode(), ""),
	)
	desktop.workers.Wait()
	request := desktopRequest(http.MethodGet, "/result", "")
	request.AddCookie(returned.Result().Cookies()[0])
	result := serveDesktopRequest(desktop, request)
	body := result.Body.String()
	if result.Code != http.StatusOK ||
		!strings.Contains(body, "Controller did not confirm that it saved the connection") ||
		strings.Contains(body, "private transfer failure") ||
		strings.Contains(body, fixture.transfer.Credentials.AccessToken) {
		t.Fatal("the failure page did not identify the failed stage safely")
	}
}

func desktopAuthorization(t *testing.T, response *httptest.ResponseRecorder) *url.URL {
	t.Helper()
	if response.Code != http.StatusOK {
		t.Fatalf("authorization response status was %d", response.Code)
	}
	var result struct {
		Authorization string `json:"authorization"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	authorization, err := url.Parse(result.Authorization)
	if err != nil || !authorization.IsAbs() {
		t.Fatal("received an invalid provider authorization URL")
	}
	return authorization
}

type desktopSignInFixture struct {
	checkErr     error
	transferErr  error
	checked      string
	checks       int
	completed    string
	transfer     api.OperatorChatLinkComplete
	completeGate chan struct{}
}

func (fixture *desktopSignInFixture) CheckOperatorChatLink(_ context.Context, code string) error {
	fixture.checked = code
	fixture.checks++
	return fixture.checkErr
}

func (fixture *desktopSignInFixture) CompleteOperatorChatLink(
	_ context.Context,
	input api.OperatorChatLinkComplete,
) (api.OperatorChatConnection, error) {
	fixture.transfer = input
	return api.OperatorChatConnection{}, fixture.transferErr
}

func (fixture *desktopSignInFixture) Complete(
	ctx context.Context,
	_ *operatorchatlink.Attempt,
	callback url.Values,
) (operatorchatlink.Credentials, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		return operatorchatlink.Credentials{}, errors.New("provider callback was not bounded")
	}
	if fixture.completeGate != nil {
		select {
		case <-ctx.Done():
			return operatorchatlink.Credentials{}, ctx.Err()
		case <-fixture.completeGate:
		}
	}
	fixture.completed = callback.Get("code")
	return operatorchatlink.Credentials{AccessToken: "private-access-token", RefreshToken: "private-refresh-token"}, nil
}

func (*desktopSignInFixture) Models(_ context.Context, _ string) ([]operatorchatlink.Model, error) {
	return []operatorchatlink.Model{{Slug: "example-model"}}, nil
}

func (*desktopSignInFixture) Revoke(_ context.Context, _ operatorchatlink.Credentials) error {
	return nil
}

func testChatDesktop(t *testing.T, fixture *desktopSignInFixture) *chatDesktop {
	t.Helper()
	return &chatDesktop{
		ctx: t.Context(), origin: "https://controller.example.test:8443", hostID: operatorchatlink.NewHostID(),
		provider: fixture, controller: fixture,
	}
}

func desktopRequest(method, target, body string) *http.Request {
	request := httptest.NewRequest(method, chatDesktopOrigin+target, strings.NewReader(body))
	request.URL.Scheme, request.URL.Host = "", ""
	request.RemoteAddr = "127.0.0.1:31025"
	return request
}

func desktopHandoffRequest(code string) *http.Request {
	request := desktopRequest(http.MethodPost, "/connect", url.Values{"code": {code}}.Encode())
	request.Header.Set("Origin", chatDesktopOrigin)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return request
}

func serveDesktopRequest(desktop *chatDesktop, request *http.Request) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	desktop.ServeHTTP(response, request)
	return response
}
