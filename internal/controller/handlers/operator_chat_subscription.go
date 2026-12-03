package handlers

import (
	"context"
	"net/http"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/danielgtaylor/huma/v2"
)

type operatorChatLinkInput struct {
	Body apiTypes.OperatorChatLinkComplete
}

type operatorChatLinkCheckInput struct {
	Body apiTypes.OperatorChatLinkCheck
}

func (routes operatorChatRoutes) registerSubscriptionLinks() {
	base := operatorChatPath + "/connections/chatgpt"
	huma.Register(routes.server.API, routes.operation("operator-chat.chatgpt.start", http.MethodPost,
		base+"/start", "Start a one-time ChatGPT connection handoff", 200), routes.startSubscriptionLink)
	huma.Register(routes.server.API, routes.operation("operator-chat.chatgpt.check", http.MethodPost,
		base+"/check", "Verify a ChatGPT handoff before opening the provider", 204), routes.checkSubscriptionLink)
	huma.Register(routes.server.API, routes.operation(
		"operator-chat.chatgpt.complete",
		http.MethodPost,
		base+"/complete",
		"Complete a ChatGPT connection handoff from the workstation",
		201,
	), routes.completeSubscriptionLink)
	routes.server.setRoutePolicy("POST /api/v1"+base+"/start", routePolicy{body: bodyless})
	routes.server.setRoutePolicy("POST /api/v1"+base+"/check", routePolicy{body: jsonBody})
	routes.server.setRoutePolicy("POST /api/v1"+base+"/complete", routePolicy{body: jsonBody})
}

func (routes operatorChatRoutes) checkSubscriptionLink(
	ctx context.Context,
	input *operatorChatLinkCheckInput,
) (*struct{}, error) {
	return nil, routes.Links.Check(ctx, input.Body.Code)
}

func (routes operatorChatRoutes) startSubscriptionLink(
	ctx context.Context, input *OperatorChatHeaders,
) (*operatorChatOutput[apiTypes.OperatorChatLinkStart], error) {
	link, err := routes.Links.Start(ctx, operatorChatCookieCredential(input.Cookie))
	return privateChatResponse(link), err
}

func (routes operatorChatRoutes) completeSubscriptionLink(
	ctx context.Context, input *operatorChatLinkInput,
) (*operatorChatOutput[apiTypes.OperatorChatConnection], error) {
	connection, err := routes.Links.Complete(ctx, input.Body)
	return privateChatResponse(connection), err
}
