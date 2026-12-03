package handlers

import (
	"context"
	"net/http"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type operatorChatCookieOutput struct {
	SetCookie    string `header:"Set-Cookie"`
	CacheControl string `header:"Cache-Control"`
}

func (routes operatorChatRoutes) registerBrowser() {
	base := operatorChatPath
	server := routes.server
	huma.Register(server.API, routes.operation("operator-chat.browser", http.MethodPost,
		base+"/browser", "Open AI Chat for this private Console browser", 204), routes.openBrowser)
	huma.Register(server.API, routes.operation("operator-chat.auth.logout", http.MethodPost,
		base+"/auth/logout", "Revoke the current AI Chat CLI credential", 204), routes.logoutCLI)
	huma.Register(server.API, routes.operation("operator-chat.auth.cli", http.MethodPost,
		base+"/auth/cli", "Issue a short-lived AI Chat CLI credential", 200), routes.cliSession)
	for _, path := range []string{"/browser", "/auth/logout", "/auth/cli"} {
		server.setRoutePolicy("POST /api/v1"+base+path, routePolicy{body: bodyless})
	}
}

func (routes operatorChatRoutes) openBrowser(
	ctx context.Context,
	input *OperatorChatHeaders,
) (*operatorChatCookieOutput, error) {
	if input.Authorization != "" {
		return nil, errs.New(errs.KindRequestForbidden, "Use the private Console to open an AI Chat browser session")
	}
	if credential := operatorChatCookieCredential(input.Cookie); credential != "" {
		if err := routes.Auth.ValidateBrowser(ctx, credential); err == nil {
			return &operatorChatCookieOutput{CacheControl: "no-store"}, nil
		} else if kind, ok := errs.KindOf(err); !ok || kind != errs.KindRequestForbidden {
			return nil, err
		}
	}
	session, err := routes.Auth.OpenBrowser(ctx)
	if err != nil {
		return nil, err
	}
	cookie := &http.Cookie{
		Name: operatorChatCookie, Value: session.Credential, Path: "/api/v1" + operatorChatPath,
		Expires: session.ExpiresAt, HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode,
	}
	return &operatorChatCookieOutput{SetCookie: cookie.String(), CacheControl: "no-store"}, nil
}

func (routes operatorChatRoutes) logoutCLI(ctx context.Context, input *OperatorChatHeaders) (*struct{}, error) {
	if input.Authorization == "" {
		return nil, errs.New(errs.KindRequestForbidden, "An AI Chat CLI credential is required")
	}
	return nil, routes.Auth.RevokeCLISession(ctx, input.chatCredential())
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
