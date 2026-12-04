package handlers

import (
	"context"
	"net/http"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
)

type operatorChatSetupOriginKey struct{}

type operatorChatSetupInput struct {
	Body apiTypes.OperatorChatSetup
}

func (routes operatorChatRoutes) registerSetup() {
	path := operatorChatPath + "/setup"
	operation := routes.operation(
		"operator-chat.setup",
		http.MethodPost,
		path,
		"Enable AI Chat for the private HTTPS Console",
		200,
	)
	operation.Middlewares = huma.Middlewares{routes.setupOrigin}
	huma.Register(routes.server.API, operation, routes.setup)
	routes.server.setRoutePolicy("POST /api/v1"+path, routePolicy{body: jsonBody})
}

func (routes operatorChatRoutes) setupOrigin(ctx huma.Context, next func(huma.Context)) {
	request, writer := humago.Unwrap(ctx)
	origin := request.Header.Get("Origin")
	if !operatorChatRequestMatches(request, origin) {
		routes.server.writeRequestProblem(
			writer,
			http.StatusForbidden,
			"Open the entered private HTTPS Console address to enable AI Chat",
		)
		return
	}
	next(huma.WithValue(ctx, operatorChatSetupOriginKey{}, origin))
}

func (routes operatorChatRoutes) setup(
	ctx context.Context, input *operatorChatSetupInput,
) (*operatorChatOutput[apiTypes.OperatorChatStatus], error) {
	if routes.Chat == nil || routes.Auth == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "AI Chat setup is unavailable")
	}
	origin, _ := ctx.Value(operatorChatSetupOriginKey{}).(string)
	if err := routes.Auth.Enable(ctx, input.Body.Origin, origin); err != nil {
		return nil, err
	}
	ctx = context.WithValue(ctx, operatorChatOriginKey{}, true)
	return routes.status(ctx, &OperatorChatHeaders{})
}
