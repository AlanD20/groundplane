package handlers

import (
	"context"
	"io"
	"net/http"
	"strings"

	"github.com/AlanD20/groundplane/internal/controller/operatorchatauth"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/danielgtaylor/huma/v2"
)

type operatorChatInviteInput struct {
	Body apiTypes.OperatorChatInvitation
}

type operatorChatFinishInput struct {
	Body apiTypes.OperatorChatCeremonyResponse
}

type operatorChatCookieOutput struct {
	SetCookie    string `header:"Set-Cookie"`
	CacheControl string `header:"Cache-Control"`
}

func (routes operatorChatRoutes) registerAuthentication() {
	server := routes.server
	base := operatorChatPath + "/auth"
	huma.Register(server.API, routes.operation("operator-chat.auth.register.start", http.MethodPost,
		base+"/register/start", "Start operator passkey registration", 200), routes.registerStart)
	huma.Register(server.API, routes.operation("operator-chat.auth.register.finish", http.MethodPost,
		base+"/register/finish", "Verify and enroll an operator passkey", 204), routes.registerFinish)
	huma.Register(server.API, routes.operation("operator-chat.auth.login.start", http.MethodPost,
		base+"/login/start", "Start operator passkey sign-in", 200), routes.loginStart)
	huma.Register(server.API, routes.operation("operator-chat.auth.login.finish", http.MethodPost,
		base+"/login/finish", "Verify an operator passkey and sign in", 204), routes.loginFinish)
	huma.Register(server.API, routes.operation("operator-chat.auth.logout", http.MethodPost,
		base+"/logout", "End the operator session", 204), routes.logout)
	huma.Register(server.API, routes.operation("operator-chat.auth.cli", http.MethodPost,
		base+"/cli", "Issue a short-lived CLI credential from an active passkey session", 200), routes.cliSession)
	for _, path := range []string{"/register/start", "/register/finish", "/login/start", "/login/finish"} {
		server.setRoutePolicy("POST /api/v1"+base+path, routePolicy{body: jsonBody})
	}
	server.setRoutePolicy("POST /api/v1"+base+"/logout", routePolicy{body: bodyless})
	server.setRoutePolicy("POST /api/v1"+base+"/cli", routePolicy{body: bodyless})
}

func (routes operatorChatRoutes) registerStart(
	ctx context.Context,
	input *operatorChatInviteInput,
) (*operatorChatOutput[apiTypes.OperatorChatCeremony], error) {
	ceremony, err := routes.Auth.BeginRegistration(ctx, input.Body.Invitation)
	return chatCeremony(ceremony, err)
}

func (routes operatorChatRoutes) loginStart(
	ctx context.Context, _ *struct{},
) (*operatorChatOutput[apiTypes.OperatorChatCeremony], error) {
	ceremony, err := routes.Auth.BeginLogin(ctx)
	return chatCeremony(ceremony, err)
}

func chatCeremony(
	ceremony operatorchatauth.Ceremony, err error,
) (*operatorChatOutput[apiTypes.OperatorChatCeremony], error) {
	if err != nil {
		return nil, err
	}
	return privateChatResponse(apiTypes.OperatorChatCeremony{
		ID: ceremony.ID, Options: string(ceremony.Options), ExpiresAt: ceremony.ExpiresAt,
	}), nil
}

func (routes operatorChatRoutes) registerFinish(
	ctx context.Context, input *operatorChatFinishInput,
) (*operatorChatCookieOutput, error) {
	request := passkeyResponseRequest(ctx, input.Body.Credential, routes.Auth.Origin())
	session, err := routes.Auth.FinishRegistration(ctx, input.Body.ID, request)
	return chatSessionCookie(session, err)
}

func (routes operatorChatRoutes) loginFinish(
	ctx context.Context, input *operatorChatFinishInput,
) (*operatorChatCookieOutput, error) {
	request := passkeyResponseRequest(ctx, input.Body.Credential, routes.Auth.Origin())
	session, err := routes.Auth.FinishLogin(ctx, input.Body.ID, request)
	return chatSessionCookie(session, err)
}

func passkeyResponseRequest(ctx context.Context, value, origin string) *http.Request {
	// The route middleware has already verified the browser origin. The
	// WebAuthn library independently verifies the signed origin in the body.
	return (&http.Request{
		Header: http.Header{"Content-Type": {"application/json"}, "Origin": {origin}},
		Body:   io.NopCloser(strings.NewReader(value)),
	}).WithContext(ctx)
}

func chatSessionCookie(session operatorchatauth.Session, err error) (*operatorChatCookieOutput, error) {
	if err != nil {
		return nil, err
	}
	cookie := operatorChatSessionCookie(session.Credential)
	cookie.Expires = session.ExpiresAt
	return &operatorChatCookieOutput{SetCookie: cookie.String(), CacheControl: "no-store"}, nil
}

func operatorChatSessionCookie(credential string) *http.Cookie {
	return &http.Cookie{
		Name: operatorChatCookie, Value: credential, Path: "/api/v1" + operatorChatPath,
		HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode,
	}
}

func (routes operatorChatRoutes) logout(
	ctx context.Context, input *OperatorChatHeaders,
) (*operatorChatCookieOutput, error) {
	if err := routes.Auth.RevokeSession(ctx, input.chatCredential()); err != nil {
		return nil, err
	}
	cookie := operatorChatSessionCookie("")
	cookie.MaxAge = -1
	return &operatorChatCookieOutput{SetCookie: cookie.String(), CacheControl: "no-store"}, nil
}

func (routes operatorChatRoutes) cliSession(
	ctx context.Context, input *OperatorChatHeaders,
) (*operatorChatOutput[apiTypes.OperatorChatCLISession], error) {
	session, err := routes.Auth.IssueCLISession(ctx, operatorChatCookieCredential(input.Cookie))
	if err != nil {
		return nil, err
	}
	return privateChatResponse(apiTypes.OperatorChatCLISession{
		Credential: session.Credential, ExpiresAt: session.ExpiresAt,
	}), nil
}
