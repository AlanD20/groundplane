package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatauth"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
)

const operatorChatPath = "/operator-chat"
const operatorChatCookie = "__Secure-groundplane-operator-chat"

type operatorChatOriginKey struct{}

type OperatorChatOptions struct {
	Chat        *operatorchat.Service
	Auth        *operatorchatauth.Service
	Connections *operatorchat.Connections
	Links       *operatorchat.SubscriptionLinks
}

type operatorChatRoutes struct {
	OperatorChatOptions
	server *Server
}

type OperatorChatHeaders struct {
	Cookie        string `header:"Cookie"`
	Authorization string `header:"Authorization"`
}

func (input OperatorChatHeaders) chatCredential() string {
	if input.Authorization != "" {
		token, _ := strings.CutPrefix(input.Authorization, "Bearer ")
		if token == input.Authorization {
			return ""
		}
		return token
	}
	return operatorChatCookieCredential(input.Cookie)
}

type OperatorChatWrite struct {
	OperatorChatHeaders
	Key string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
}

type OperatorChatSessionPath struct {
	ID string `path:"id" pattern:"^[0-7][0-9A-HJKMNP-TV-Z]{25}$"`
}

type operatorChatCreateInput struct {
	OperatorChatWrite
	Body apiTypes.OperatorChatCreateSession
}

type operatorChatAccessInput struct {
	OperatorChatWrite
	OperatorChatSessionPath
	Body apiTypes.OperatorChatAccess
}

type operatorChatConnectionInput struct {
	OperatorChatWrite
	Body apiTypes.OperatorChatCreateConnection
}

type operatorChatConnectionDeleteInput struct {
	OperatorChatWrite
	ID string `path:"connection_id" pattern:"^[a-f0-9]{32}$"`
}

type operatorChatModelsInput struct {
	OperatorChatHeaders
	ID string `path:"connection_id" pattern:"^[a-f0-9]{32}$"`
}

type operatorChatMessageInput struct {
	OperatorChatWrite
	OperatorChatSessionPath
	Body apiTypes.OperatorChatMessage
}

type operatorChatApprovalInput struct {
	OperatorChatWrite
	OperatorChatSessionPath
	ApprovalID string `path:"approval_id" pattern:"^[0-7][0-9A-HJKMNP-TV-Z]{25}$"`
	Body       apiTypes.OperatorChatApprovalDecision
}

type operatorChatSessionWriteInput struct {
	OperatorChatWrite
	OperatorChatSessionPath
}

type operatorChatEventsInput struct {
	OperatorChatHeaders
	OperatorChatSessionPath
	After    uint64 `query:"after"`
	StreamID string `query:"stream_id" required:"true" pattern:"^[0-7][0-9A-HJKMNP-TV-Z]{25}$"`
}

type operatorChatHistoryInput struct {
	OperatorChatHeaders
	Limit  int `query:"limit" default:"25" minimum:"1" maximum:"100"`
	Offset int `query:"offset" minimum:"0" maximum:"10000"`
}

type operatorChatOpenHistoryInput struct {
	OperatorChatHeaders
	OperatorChatSessionPath
}

type operatorChatOutput[T any] struct {
	CacheControl string `header:"Cache-Control"`
	Body         T
}

func (s *Server) registerOperatorChat(options OperatorChatOptions) {
	routes := operatorChatRoutes{OperatorChatOptions: options, server: s}
	base := operatorChatPath
	session := base + "/sessions/{id}"
	history := base + "/history"
	huma.Register(
		s.API,
		routes.operation("operator-chat.status", http.MethodGet, base, "Read operator chat status", 200),
		routes.status,
	)
	routes.registerSetup()
	huma.Register(
		s.API,
		routes.operation("operator-chat.create", http.MethodPost, base+"/sessions", "Start a read-only chat", 201),
		routes.create,
	)
	huma.Register(s.API, routes.operation("operator-chat.history.list", http.MethodGet,
		history, "List saved chat conversations", 200), routes.history)
	huma.Register(s.API, routes.operation("operator-chat.history.open", http.MethodPost,
		history+"/{id}/open", "Open a saved chat conversation", 200), routes.openHistory)
	huma.Register(
		s.API,
		routes.operation("operator-chat.access", http.MethodPut, session+"/access", "Change chat access", 200),
		routes.access,
	)
	huma.Register(s.API, routes.operation("operator-chat.connections.create", http.MethodPost,
		base+"/connections", "Add a model connection", 201), routes.connect)
	huma.Register(s.API, routes.operation("operator-chat.connections.models", http.MethodGet,
		base+"/connections/{connection_id}/models", "List available models for this connection", 200), routes.models)
	huma.Register(s.API, routes.operation("operator-chat.connections.remove", http.MethodDelete,
		base+"/connections/{connection_id}", "Disconnect a model", 204), routes.disconnect)
	huma.Register(
		s.API,
		routes.operation("operator-chat.send", http.MethodPost, session+"/messages", "Send a chat message", 202),
		routes.send,
	)
	huma.Register(s.API, routes.operation("operator-chat.approval", http.MethodPost,
		session+"/approvals/{approval_id}", "Decide an exact operator chat proposal", 204), routes.approve)
	huma.Register(
		s.API,
		routes.operation("operator-chat.stop", http.MethodPost, session+"/stop", "Stop the chat turn", 204),
		routes.stop,
	)
	huma.Register(s.API, routes.operation("operator-chat.delete", http.MethodDelete,
		session, "Delete the conversation and cancel its pending work", 204), routes.deleteSession)
	stream := routes.operation("operator-chat.events", http.MethodGet, session+"/events", "Stream chat events", 200)
	eventSchema := openAPISchema[apiTypes.OperatorChatEvent](s.API.OpenAPI().Components.Schemas, "OperatorChatEvent")
	stream.Responses = map[string]*huma.Response{"200": {
		Description: "Resumable operator chat events",
		Content:     map[string]*huma.MediaType{"text/event-stream": {Schema: eventSchema}},
	}}
	huma.Register(s.API, stream, routes.events)
	s.setRoutePolicy("GET /api/v1"+session+"/events", routePolicy{streaming: true})
	for _, path := range []string{base + "/sessions", base + "/connections", session + "/messages", session + "/approvals/{approval_id}"} {
		s.setRoutePolicy("POST /api/v1"+path, routePolicy{body: jsonBody})
	}
	s.setRoutePolicy("PUT /api/v1"+session+"/access", routePolicy{body: jsonBody})
	s.setRoutePolicy("POST /api/v1"+session+"/stop", routePolicy{body: bodyless})
	s.setRoutePolicy("POST /api/v1"+history+"/{id}/open", routePolicy{body: bodyless})
	s.setRoutePolicy("DELETE /api/v1"+session, routePolicy{body: bodyless})
	routes.registerBrowser()
	routes.registerSubscriptionLinks()
}

func (routes operatorChatRoutes) history(
	ctx context.Context, input *operatorChatHistoryInput,
) (*operatorChatOutput[[]apiTypes.OperatorChatHistoryItem], error) {
	items, err := routes.Chat.History(ctx, input.chatCredential(), input.Offset, input.Limit)
	return privateChatResponse(items), err
}

func (routes operatorChatRoutes) openHistory(
	ctx context.Context, input *operatorChatOpenHistoryInput,
) (*operatorChatOutput[apiTypes.OperatorChatSession], error) {
	session, err := routes.Chat.OpenHistory(ctx, input.chatCredential(), input.ID)
	return privateChatResponse(session), err
}

func (routes operatorChatRoutes) operation(id, method, path, summary string, status int) huma.Operation {
	operation := huma.Operation{
		OperationID: id, Method: method, Path: path, Summary: summary, DefaultStatus: status,
		Tags: []string{"Operator Chat"}, MaxBodyBytes: 64 << 10,
		Errors: []int{http.StatusForbidden, http.StatusConflict, http.StatusNotFound, http.StatusServiceUnavailable},
	}
	if id == "operator-chat.status" {
		operation.Middlewares = huma.Middlewares{routes.statusOrigin}
	} else {
		operation.Middlewares = huma.Middlewares{routes.checkOrigin}
	}
	return operation
}

func (routes operatorChatRoutes) checkOrigin(ctx huma.Context, next func(huma.Context)) {
	request, writer := humago.Unwrap(ctx)
	if routes.Auth == nil || !routes.originAllowed(request) {
		routes.server.writeRequestProblem(
			writer,
			http.StatusForbidden,
			"operator chat requires the configured private HTTPS Console",
		)
		return
	}
	next(ctx)
}

func (routes operatorChatRoutes) statusOrigin(ctx huma.Context, next func(huma.Context)) {
	request, _ := humago.Unwrap(ctx)
	next(huma.WithValue(ctx, operatorChatOriginKey{}, routes.originAllowed(request)))
}

func (routes operatorChatRoutes) originAllowed(request *http.Request) bool {
	if routes.Auth == nil {
		return false
	}
	return operatorChatRequestMatches(request, routes.Auth.Origin())
}

func operatorChatRequestMatches(request *http.Request, expected string) bool {
	if expected == "" || !operatorChatHTTPS(request) ||
		len(request.Header.Values("Origin")) > 1 || len(request.Header.Values("Sec-Fetch-Site")) > 1 {
		return false
	}
	origin, err := url.Parse(expected)
	if err != nil || origin.Scheme != "https" {
		return false
	}
	host := request.Host
	if origin.Port() == "" {
		host = strings.TrimSuffix(host, ":443")
	}
	if !strings.EqualFold(host, origin.Host) {
		return false
	}
	source := request.Header.Get("Sec-Fetch-Site")
	if source != "" && source != "same-origin" && source != "none" {
		return false
	}
	provided := request.Header.Get("Origin")
	if request.Method == http.MethodGet {
		return provided == "" || provided == expected
	}
	return provided == expected
}

func operatorChatHTTPS(request *http.Request) bool {
	if request.TLS != nil {
		return true
	}
	// Only the Controller host's local TLS proxy may assert HTTPS. Check
	// the socket peer and require one unambiguous assertion.
	peer, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil || !net.ParseIP(peer).IsLoopback() {
		return false
	}
	protocols := request.Header.Values("X-Forwarded-Proto")
	return len(protocols) == 1 && protocols[0] == "https"
}

func operatorChatCookieCredential(header string) string {
	request := http.Request{Header: http.Header{"Cookie": []string{header}}}
	cookie, err := request.Cookie(operatorChatCookie)
	if err != nil {
		return ""
	}
	return cookie.Value
}

func privateChatResponse[T any](body T) *operatorChatOutput[T] {
	return &operatorChatOutput[T]{CacheControl: "no-store", Body: body}
}

func (routes operatorChatRoutes) status(
	ctx context.Context,
	input *OperatorChatHeaders,
) (*operatorChatOutput[apiTypes.OperatorChatStatus], error) {
	status := apiTypes.OperatorChatStatus{
		Hosts: []apiTypes.OperatorChatHost{}, Connections: []apiTypes.OperatorChatConnection{},
	}
	if routes.Chat != nil && routes.Auth != nil {
		status.Origin = routes.Auth.Origin()
		status.Enabled = status.Origin != ""
	}
	privateOrigin, _ := ctx.Value(operatorChatOriginKey{}).(bool)
	if !status.Enabled || !privateOrigin {
		return privateChatResponse(status), nil
	}
	status.Available = true
	actor, err := routes.Auth.Authorize(ctx, input.chatCredential())
	if err != nil {
		kind, recognized := errs.KindOf(err)
		if !recognized || kind != errs.KindRequestForbidden {
			return nil, err
		}
		return privateChatResponse(status), nil
	}
	status.Authenticated = true
	for _, host := range actor.Hosts {
		status.Hosts = append(status.Hosts, host.OperatorChatHost)
	}
	status.Connections, err = routes.Connections.List(ctx, actor.OperatorID)
	return privateChatResponse(status), err
}

func (routes operatorChatRoutes) create(
	ctx context.Context, input *operatorChatCreateInput,
) (*operatorChatOutput[apiTypes.OperatorChatSession], error) {
	view, err := routes.Chat.Create(ctx, input.chatCredential(), input.Key, input.Body)
	return privateChatResponse(view), err
}

func (routes operatorChatRoutes) access(
	ctx context.Context, input *operatorChatAccessInput,
) (*operatorChatOutput[apiTypes.OperatorChatSession], error) {
	view, err := routes.Chat.SetAccess(ctx, input.chatCredential(), input.ID, input.Key, input.Body)
	return privateChatResponse(view), err
}

func (routes operatorChatRoutes) connect(
	ctx context.Context, input *operatorChatConnectionInput,
) (*operatorChatOutput[apiTypes.OperatorChatConnection], error) {
	actor, err := routes.Auth.Authorize(ctx, input.chatCredential())
	if err != nil {
		return nil, err
	}
	connection, err := routes.Connections.Create(ctx, actor.OperatorID, input.Key, input.Body)
	return privateChatResponse(connection), err
}

func (routes operatorChatRoutes) disconnect(
	ctx context.Context,
	input *operatorChatConnectionDeleteInput,
) (*struct{}, error) {
	actor, err := routes.Auth.Authorize(ctx, input.chatCredential())
	if err != nil {
		return nil, err
	}
	return nil, routes.Chat.Disconnect(ctx, actor.OperatorID, input.ID)
}

func (routes operatorChatRoutes) models(
	ctx context.Context, input *operatorChatModelsInput,
) (*operatorChatOutput[[]apiTypes.OperatorChatModel], error) {
	actor, err := routes.Auth.Authorize(ctx, input.chatCredential())
	if err != nil {
		return nil, err
	}
	models, err := routes.Connections.Models(ctx, actor.OperatorID, input.ID)
	return privateChatResponse(models), err
}

func (routes operatorChatRoutes) send(ctx context.Context, input *operatorChatMessageInput) (*struct{}, error) {
	return nil, routes.Chat.Send(ctx, input.chatCredential(), input.ID, input.Key, input.Body)
}

func (routes operatorChatRoutes) approve(ctx context.Context, input *operatorChatApprovalInput) (*struct{}, error) {
	return nil, routes.Chat.Decide(ctx, input.chatCredential(), input.ID, input.ApprovalID, input.Body.Approve)
}

func (routes operatorChatRoutes) stop(ctx context.Context, input *operatorChatSessionWriteInput) (*struct{}, error) {
	return nil, routes.Chat.Stop(ctx, input.chatCredential(), input.ID, input.Key)
}

func (routes operatorChatRoutes) deleteSession(
	ctx context.Context,
	input *operatorChatSessionWriteInput,
) (*struct{}, error) {
	return nil, routes.Chat.Delete(ctx, input.chatCredential(), input.ID)
}

func (routes operatorChatRoutes) events(
	ctx context.Context, input *operatorChatEventsInput,
) (*huma.StreamResponse, error) {
	credential := input.chatCredential()
	batch, changed, err := routes.Chat.Events(ctx, credential, input.ID, input.StreamID, input.After)
	if err != nil {
		return nil, err
	}
	return &huma.StreamResponse{Body: func(ctx huma.Context) {
		request, writer := humago.Unwrap(ctx)
		if !acceptsEventStream(request) {
			routes.server.writeRequestProblem(writer, http.StatusNotAcceptable, "chat events require text/event-stream")
			return
		}
		stream, cancel := context.WithTimeout(request.Context(), 45*time.Second)
		defer cancel()
		frames := make(chan []byte)
		go routes.chatFrames(stream, frames, input, credential, batch, changed)
		routes.server.writeSSE(writer, request.WithContext(stream), frames)
	}}, nil
}

func (routes operatorChatRoutes) chatFrames(
	ctx context.Context,
	frames chan<- []byte,
	input *operatorChatEventsInput,
	credential string,
	batch []apiTypes.OperatorChatEvent,
	changed <-chan struct{},
) {
	defer close(frames)
	after := input.After
	pulse := time.NewTicker(10 * time.Second)
	defer pulse.Stop()
	for {
		for _, event := range batch {
			raw, err := json.Marshal(event)
			if err != nil {
				return
			}
			frame := fmt.Appendf(nil, "id: %d\nevent: chat\ndata: %s\n\n", event.Sequence, raw)
			select {
			case frames <- frame:
				after = event.Sequence
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-pulse.C:
		}
		var err error
		batch, changed, err = routes.Chat.Events(ctx, credential, input.ID, input.StreamID, after)
		if err != nil {
			return
		}
	}
}
