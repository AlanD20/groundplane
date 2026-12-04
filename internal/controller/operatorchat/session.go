// Package operatorchat owns scoped model turns and the operator approval boundary.
package operatorchat

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	sessionLifetime   = 8 * time.Hour
	sessionIdle       = 30 * time.Minute
	turnLifetime      = 2 * time.Minute
	approvalLifetime  = 5 * time.Minute
	maxSessions       = 128
	maxEvents         = 512
	maxReplayEvents   = max(maxEvents, operatorchathistory.MaxMessages+operatorchathistory.MaxTaskCandidates+1)
	maxHistory        = 24
	maxMessageBytes   = 16_000
	maxToolOutput     = 12_000
	maxToolsPerTurn   = 8
	maxPendingActions = 8
)

type Authorization interface {
	Authorize(ctx context.Context, sessionCredential string) (Authority, error)
}

type ConnectionSource interface {
	Inference(ctx context.Context, operatorID, connectionID string) (operatorchatmodel.Request, error)
	ResolveModel(ctx context.Context, operatorID, connectionID, selected string) (string, error)
	Delete(ctx context.Context, operatorID, connectionID string) error
}

type Model interface {
	Stream(context.Context, operatorchatmodel.Request, func(string) error) (operatorchatmodel.Result, error)
}

type Knowledge interface {
	ConsoleGuidanceAvailable() bool
	Primer(consoleGuidance bool) string
}

type Action struct {
	HostID     string
	ResourceID string
	Target     string
	Title      string
	Command    string
	Revision   string
	Input      json.RawMessage
	// ModelReview is an allowlisted summary for the current model turn. The
	// operator's Command and the sealed Input remain separate.
	ModelReview string
	command     *hostCommandPlan
	secretCheck *approvedSecretCheck
}

type Outcome struct {
	Text   string
	TaskID string
}

// Tool implementations construct plans through their owning Controller
// capability. Execute applies ordinary effects. Mutation implementations
// must fence the planned revision and reuse the supplied idempotency key.
// Secret checks use the dedicated one-use approval path.
type Tool struct {
	operatorchatmodel.Tool
	Writes            bool
	Host              bool
	restrictedCommand bool
	// TenantSafe opts a tool into named Tenant grants only after the tool
	// enforces tenancy or its authority is independent and already scoped.
	TenantSafe bool
	Plan       func(ctx context.Context, actor Authority, input json.RawMessage) (Action, error)
	Execute    func(ctx context.Context, actor Authority, action Action, key string) (Outcome, error)
}

type Service struct {
	auth            Authorization
	connections     ConnectionSource
	model           Model
	knowledge       Knowledge
	tools           map[string]Tool
	toolNames       []string
	now             func() time.Time
	audit           *slog.Logger
	history         operatorchathistory.Store
	taskCandidates  operatorchathistory.TaskCandidateStore
	readNativeTasks nativeTaskLookup

	mu            sync.Mutex
	sessions      map[string]*session
	disconnecting map[ownedConnection]struct{}
	creating      map[ownedConnection]*connectionCreations
}

type ownedConnection struct {
	owner string
	id    string
}

type connectionCreations struct {
	count int
}

type session struct {
	id               string
	streamID         string
	owner            string
	createKey        string
	initial          api.OperatorChatCreateSession
	connectionID     string
	model            string
	page             string
	grant            grant
	created          time.Time
	lastActivity     time.Time
	revision         uint64
	scopeVersion     uint64
	cancel           context.CancelFunc
	busy             bool
	disconnected     bool
	refreshTaskLinks bool
	history          []operatorchatmodel.Message
	consoleGuidance  bool
	events           []api.OperatorChatEvent
	nextSequence     uint64
	changed          chan struct{}
	approvals        map[string]approval
	decisions        map[string]bool
	messages         map[string]messageReceipt
	controls         map[string]controlReceipt
}

type controlReceipt struct {
	kind   string
	access api.OperatorChatAccess
}

func sameAccess(a, b api.OperatorChatAccess) bool {
	return a.Mode == b.Mode && a.Hosts == b.Hosts && slices.Equal(a.AgentIDs, b.AgentIDs) &&
		sameHostCommandPolicy(a.HostCommandPolicy, b.HostCommandPolicy)
}

// acceptControl records the request before it changes the session. A retry
// observes the latest state without applying an older command to that state.
func (current *session) acceptControl(key string, receipt controlReceipt) (bool, error) {
	if prior, exists := current.controls[key]; exists {
		if prior.kind == receipt.kind && sameAccess(prior.access, receipt.access) {
			return false, nil
		}
		return false, errs.New(errs.KindStateConflict, "idempotency key was already used for a different chat control")
	}
	if len(current.controls) >= maxEvents {
		// Invalidate the conversation so the ceiling cannot preserve a grant
		// or running turn that the operator was trying to revoke.
		current.invalidate()
		current.history = nil
		current.lastActivity = time.Time{}
		return false, errs.New(errs.KindStateConflict, "chat control limit reached, start a new conversation")
	}
	receipt.access.AgentIDs = slices.Clone(receipt.access.AgentIDs)
	current.controls[key] = receipt
	return true, nil
}

type approval struct {
	tool         string
	action       Action
	arguments    json.RawMessage
	scopeVersion uint64
	expiresAt    time.Time
}

func New(auth Authorization, connections ConnectionSource, model Model, knowledge Knowledge, tools []Tool) *Service {
	index := make(map[string]Tool, len(tools))
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		if _, exists := index[tool.Name]; exists || tool.Name == "" || tool.Plan == nil || tool.Execute == nil {
			panic("invalid operator chat tool registration")
		}
		index[tool.Name] = tool
		names = append(names, tool.Name)
	}
	slices.Sort(names)
	return &Service{
		auth: auth, connections: connections, model: model, knowledge: knowledge,
		tools: index, toolNames: names, now: time.Now, audit: slog.Default(), sessions: make(map[string]*session),
		disconnecting: make(map[ownedConnection]struct{}),
		creating:      make(map[ownedConnection]*connectionCreations),
	}
}

// SetAuditLogger is called during startup, before exposing the service.
func (service *Service) SetAuditLogger(logger *slog.Logger) { service.audit = logger }

func (service *Service) record(current *session, event api.OperatorChatEvent) {
	current.append(event)
	switch event.Kind {
	case "tool_started", "tool_result", "approval", "scope", "stopped", "deleted":
		service.audit.Info("operator chat action", "operator", current.owner, "conversation", current.id,
			"kind", event.Kind, "tool", event.Tool, "target", event.Target,
			"approval", event.ApprovalID, "task", event.TaskID,
			"status", event.Status, "mode", current.grant.request.Mode, "host_access", current.grant.request.Hosts)
	}
}

func (service *Service) Create(
	ctx context.Context,
	credential, key string,
	input api.OperatorChatCreateSession,
) (api.OperatorChatSession, error) {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	if input.Mode != ReadOnly {
		return api.OperatorChatSession{}, errs.New(errs.KindRequestForbidden, "new chats start in read-only mode")
	}
	if len(input.Model) > 256 {
		return api.OperatorChatSession{}, errs.New(errs.KindMalformedRequest, "selected model is too long")
	}
	resolved, err := resolveGrant(input.OperatorChatAccess, actor)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	if actor.GlobalResources() {
		input.Page = contextPath(input.Page)
	} else {
		input.Page = ""
	}
	input.OperatorChatAccess = resolved.request
	connection := ownedConnection{owner: actor.OperatorID, id: input.ConnectionID}
	service.mu.Lock()
	if _, disconnecting := service.disconnecting[connection]; disconnecting {
		service.mu.Unlock()
		return api.OperatorChatSession{}, errs.New(errs.KindStateConflict, "model connection is disconnecting")
	}
	if replay, found, err := service.findCreationLocked(service.now(), actor.OperatorID, key, input); found {
		service.mu.Unlock()
		return replay, err
	}
	attempts := service.creating[connection]
	if attempts == nil {
		attempts = &connectionCreations{}
		service.creating[connection] = attempts
	}
	attempts.count++
	service.mu.Unlock()

	model, modelErr := service.connections.ResolveModel(ctx, actor.OperatorID, input.ConnectionID, input.Model)
	service.mu.Lock()
	defer service.mu.Unlock()
	// Disconnect removes the exact group of in-flight creations before starting
	// deletion. A slow provider response cannot revive it after deletion ends.
	if service.creating[connection] != attempts {
		return api.OperatorChatSession{}, errs.New(errs.KindStateConflict, "model connection was disconnected")
	}
	attempts.count--
	if attempts.count == 0 {
		delete(service.creating, connection)
	}
	now := service.now()
	if replay, found, err := service.findCreationLocked(now, actor.OperatorID, key, input); found {
		return replay, err
	}
	if modelErr != nil {
		return api.OperatorChatSession{}, modelErr
	}
	if len(service.sessions) >= maxSessions {
		return api.OperatorChatSession{}, errs.New(errs.KindRequestUnavailable, "chat session capacity reached")
	}
	created := newSession(ids.NewULID(), actor.OperatorID, input.ConnectionID, model, resolved, now)
	created.createKey, created.initial, created.page = key, input, input.Page
	if err := service.saveSession(ctx, created, now); err != nil {
		return api.OperatorChatSession{}, err
	}
	service.sessions[created.id] = created
	return created.view(), nil
}

func newSession(id, owner, connectionID, model string, access grant, now time.Time) *session {
	return &session{
		id: id, streamID: ids.NewULID(), owner: owner, connectionID: connectionID, model: model, grant: access,
		created: now, lastActivity: now, changed: make(chan struct{}),
		approvals: make(map[string]approval),
		decisions: make(map[string]bool),
		messages:  make(map[string]messageReceipt),
		controls:  make(map[string]controlReceipt),
	}
}

func (service *Service) findCreationLocked(
	now time.Time, owner, key string, input api.OperatorChatCreateSession,
) (api.OperatorChatSession, bool, error) {
	service.pruneExpiredLocked(now)
	for _, existing := range service.sessions {
		if existing.owner != owner || existing.createKey == "" || existing.createKey != key {
			continue
		}
		if existing.initial.ConnectionID == input.ConnectionID && existing.initial.Page == input.Page &&
			existing.initial.Model == input.Model &&
			sameAccess(existing.initial.OperatorChatAccess, input.OperatorChatAccess) {
			return existing.view(), true, nil
		}
		return api.OperatorChatSession{}, true, errs.New(
			errs.KindStateConflict,
			"idempotency key was already used to start a chat",
		)
	}
	return api.OperatorChatSession{}, false, nil
}

func (service *Service) pruneExpiredLocked(now time.Time) {
	for id, existing := range service.sessions {
		if existing.expired(now) {
			existing.invalidate()
			delete(service.sessions, id)
		}
	}
}

func (service *Service) SetAccess(
	ctx context.Context, credential, id, key string, input api.OperatorChatAccess,
) (api.OperatorChatSession, error) {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	resolved, err := resolveGrant(input, actor)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	current, err := service.owned(actor, id)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	accepted, err := current.acceptControl(key, controlReceipt{kind: "access", access: resolved.request})
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	if !accepted {
		return current.view(), nil
	}
	current.invalidate()
	current.grant = resolved
	if !actor.GlobalResources() {
		current.page = ""
	}
	current.history = nil
	current.lastActivity = service.now()
	service.record(
		current,
		api.OperatorChatEvent{Kind: "scope", Text: "Access updated. A new model context will be used."},
	)
	return current.view(), nil
}

func (service *Service) Stop(ctx context.Context, credential, id, key string) error {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	current, err := service.owned(actor, id)
	if err != nil {
		return err
	}
	accepted, err := current.acceptControl(key, controlReceipt{kind: "stop"})
	if err != nil || !accepted {
		return err
	}
	current.invalidate()
	current.lastActivity = service.now()
	service.record(
		current,
		api.OperatorChatEvent{Kind: "stopped", Text: "Stopped. Accepted Groundplane Tasks retain their state."},
	)
	return nil
}

func (service *Service) Delete(ctx context.Context, credential, id string) error {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.history != nil {
		if err := service.history.Delete(ctx, actor.OperatorID, id); err != nil {
			if kind, _ := errs.KindOf(err); kind != errs.KindRequestNotFound {
				return err
			}
		}
	}
	current := service.sessions[id]
	if current == nil || current.owner != actor.OperatorID {
		return nil
	}
	current.invalidate()
	service.record(current, api.OperatorChatEvent{Kind: "deleted"})
	delete(service.sessions, id)
	return nil
}

func (service *Service) Disconnect(ctx context.Context, owner, connectionID string) error {
	connection := ownedConnection{owner: owner, id: connectionID}
	service.mu.Lock()
	if _, inProgress := service.disconnecting[connection]; inProgress {
		service.mu.Unlock()
		return errs.New(errs.KindStateConflict, "model connection is disconnecting")
	}
	service.disconnecting[connection] = struct{}{}
	delete(service.creating, connection)
	for _, current := range service.sessions {
		if current.owner == owner && current.connectionID == connectionID && !current.disconnected {
			current.disconnected = true
			current.invalidate()
			current.history = nil
			service.record(
				current,
				api.OperatorChatEvent{Kind: "stopped", Text: "The model connection was disconnected."},
			)
		}
	}
	service.mu.Unlock()
	defer func() {
		service.mu.Lock()
		delete(service.disconnecting, connection)
		service.mu.Unlock()
	}()
	return service.connections.Delete(ctx, owner, connectionID)
}

// Events returns a bounded replay plus a channel closed whenever the view
// changes. Streams can wait without holding the model or the session lock.
func (service *Service) Events(
	ctx context.Context, credential, id, streamID string, after uint64,
) ([]api.OperatorChatEvent, <-chan struct{}, error) {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return nil, nil, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	current, err := service.owned(actor, id)
	if err != nil {
		return nil, nil, err
	}
	if streamID != "" && streamID != current.streamID {
		return nil, nil, errs.New(errs.KindStateConflict, "chat stream changed; reopen the saved conversation")
	}
	first := 0
	for first < len(current.events) && current.events[first].Sequence <= after {
		first++
	}
	return slices.Clone(current.events[first:]), current.changed, nil
}

func (service *Service) owned(actor Authority, id string) (*session, error) {
	current := service.sessions[id]
	if current == nil || current.owner != actor.OperatorID || current.expired(service.now()) {
		return nil, errs.New(errs.KindRequestNotFound, "chat session is unavailable")
	}
	return current, nil
}

func (current *session) view() api.OperatorChatSession {
	access := current.grant.request
	access.AgentIDs = slices.Clone(access.AgentIDs)
	access.HostCommandPolicy = cloneHostCommandPolicy(access.HostCommandPolicy)
	if access.AgentIDs == nil {
		access.AgentIDs = []string{}
	}
	return api.OperatorChatSession{
		ID: current.id, StreamID: current.streamID, ConnectionID: current.connectionID,
		Model: current.model, OperatorChatAccess: access,
	}
}

func (current *session) expired(now time.Time) bool {
	return now.Sub(current.created) >= sessionLifetime || now.Sub(current.lastActivity) >= sessionIdle
}

func (current *session) invalidate() {
	if current.cancel != nil {
		current.cancel()
		current.cancel = nil
	}
	current.busy = false
	current.revision++
	current.scopeVersion++
	clear(current.approvals)
	close(current.changed)
	current.changed = make(chan struct{})
}

func (current *session) append(event api.OperatorChatEvent) {
	current.nextSequence++
	event.Sequence = current.nextSequence
	current.events = append(current.events, event)
	if len(current.events) > maxReplayEvents {
		current.events = slices.Clone(current.events[len(current.events)-maxReplayEvents:])
	}
	close(current.changed)
	current.changed = make(chan struct{})
}

func contextPath(page string) string {
	if len(page) > 512 {
		return ""
	}
	page, _, _ = strings.Cut(page, "#")
	path, query, _ := strings.Cut(page, "?")
	if !(strings.HasPrefix(path, "/t/") || strings.HasPrefix(path, "/platform/")) ||
		strings.Contains(path, "//") {
		return ""
	}
	for _, character := range path {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || strings.ContainsRune("/_-", character)) {
			return ""
		}
	}
	if strings.HasPrefix(path, "/platform/agents/") {
		// Agent identity comes from the current host grant, rather than a URI.
		path = "/platform/agents"
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return path
	}
	selected := url.Values{}
	if service := values["service"]; len(service) == 1 && ids.Validate(ids.KindService, service[0]) == nil {
		selected.Set("service", service[0])
	}
	if task := values["task"]; len(task) == 1 && ids.Validate(ids.KindTask, task[0]) == nil {
		selected.Set("task", task[0])
	}
	if len(selected) == 0 {
		return path
	}
	return path + "?" + selected.Encode()
}
