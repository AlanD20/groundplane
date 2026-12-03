package agentchannel

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
	agentpb "github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	maximumLogTargets       = 128
	maximumLogSubscriptions = 8
	maximumQueuedLogEvents  = 128
	maximumPublicLogLine    = 32 * 1024
)

type LogScope struct {
	EnvironmentID string
	ServiceID     string
}

type LogTarget struct {
	Runtime     *agentpb.ServiceObservationTarget
	ServiceName string
}

type LogSubscription struct {
	ID      string
	Tail    uint32
	Follow  bool
	scope   LogScope
	targets []LogTarget

	registry       *Registry
	state          *sessionState
	ready          chan error
	events         chan *agentpb.LogEvent
	isReady        bool
	closed         bool
	canceling      bool
	cancelDone     chan struct{}
	cancelComplete bool
}

func (subscription *LogSubscription) Events() <-chan *agentpb.LogEvent {
	return subscription.events
}

func (subscription *LogSubscription) Scope() LogScope {
	return subscription.scope
}

func (subscription *LogSubscription) Targets() []LogTarget {
	result := append([]LogTarget(nil), subscription.targets...)
	for index := range result {
		result[index].Runtime = proto.Clone(result[index].Runtime).(*agentpb.ServiceObservationTarget)
	}
	return result
}

func (subscription *LogSubscription) Cancel(ctx context.Context) {
	if subscription != nil && subscription.registry != nil {
		subscription.registry.CancelLogs(ctx, subscription.ID)
	}
}

func (subscription *LogSubscription) Grant(ctx context.Context, count uint32) error {
	if subscription == nil || ctx == nil || count == 0 || count > maximumQueuedLogEvents {
		return errs.New(errs.KindValidationFailed, "log credit is invalid")
	}
	command := logCommand{
		message: &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_LogCredit{
			LogCredit: &agentpb.LogCredit{RequestId: subscription.ID, Count: count},
		}},
		result: make(chan error, 1),
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-subscription.state.done:
		return errs.New(errs.KindStorageUnavailable, "Agent log session ended before credit delivery")
	case subscription.state.logCommands <- command:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-subscription.state.done:
		return errs.New(errs.KindStorageUnavailable, "Agent log session ended during credit delivery")
	case err := <-command.result:
		return err
	}
}

func (registry *Registry) OpenLogs(
	ctx context.Context,
	scope LogScope,
	targets []LogTarget,
	tail uint32,
	follow bool,
) (*LogSubscription, error) {
	return registry.openLogs(ctx, scope, targets, tail, follow, nil)
}

// LogAgent identifies the Host and Agent that own an acknowledged runtime.
// Generation zero is reserved for the Controller's local Agent.
type LogAgent struct {
	HostID, AgentID      string
	EnrollmentGeneration uint64
}

func (registry *Registry) OpenLogsOnHost(
	ctx context.Context, scope LogScope, targets []LogTarget, tail uint32, selected LogAgent,
) (*LogSubscription, error) {
	if ids.Validate(ids.KindHost, selected.HostID) != nil || ids.Validate(ids.KindAgent, selected.AgentID) != nil {
		return nil, errs.New(errs.KindValidationFailed, "log subscription requires an exact Host and Agent")
	}
	return registry.openLogs(ctx, scope, targets, tail, false, &selected)
}

func (registry *Registry) openLogs(
	ctx context.Context, scope LogScope, targets []LogTarget, tail uint32, follow bool, selected *LogAgent,
) (*LogSubscription, error) {
	if registry == nil || ctx == nil || scope.EnvironmentID == "" || len(targets) > maximumLogTargets || tail > 1000 {
		return nil, errs.New(errs.KindValidationFailed, "log subscription is invalid")
	}
	if ids.Validate(ids.KindEnvironment, scope.EnvironmentID) != nil ||
		(scope.ServiceID != "" && ids.Validate(ids.KindService, scope.ServiceID) != nil) {
		return nil, errs.New(errs.KindValidationFailed, "log subscription scope is invalid")
	}
	seenSources := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		if serviceobservation.ValidateTarget(target.Runtime) != nil ||
			target.Runtime.EnvironmentId != scope.EnvironmentID ||
			target.ServiceName == "" ||
			!utf8.ValidString(target.ServiceName) {
			return nil, errs.New(errs.KindValidationFailed, "log subscription target is invalid")
		}
		if scope.ServiceID != "" && target.Runtime.ServiceId != scope.ServiceID {
			return nil, errs.New(errs.KindValidationFailed, "log subscription target is outside its scope")
		}
		sourceKey := target.Runtime.ServiceId + "/" + target.Runtime.ReleaseId
		if _, exists := seenSources[sourceKey]; exists {
			return nil, errs.New(errs.KindValidationFailed, "log subscription has a duplicate Release source")
		}
		seenSources[sourceKey] = struct{}{}
	}
	requestID, err := newLogRequestID()
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}

	registry.mu.Lock()
	if len(registry.logs) >= maximumLogSubscriptions {
		registry.mu.Unlock()
		return nil, errs.New(errs.KindStateConflict, "maximum active log subscriptions reached")
	}
	var state *sessionState
	if selected != nil {
		state = registry.selectedLogAgentLocked(*selected)
	} else {
		for _, candidate := range registry.agents {
			if candidate.online && !candidate.revoked {
				state = candidate
				break
			}
		}
	}
	if state == nil {
		registry.mu.Unlock()
		return nil, errs.New(errs.KindStorageUnavailable, "Agent is unavailable for logs")
	}
	ownedTargets := append([]LogTarget(nil), targets...)
	for index := range ownedTargets {
		ownedTargets[index].Runtime = proto.Clone(ownedTargets[index].Runtime).(*agentpb.ServiceObservationTarget)
	}
	subscription := &LogSubscription{
		ID: requestID, scope: scope, targets: ownedTargets, Tail: tail, Follow: follow,
		registry: registry, state: state, ready: make(chan error, 1),
		events: make(chan *agentpb.LogEvent, maximumQueuedLogEvents), cancelDone: make(chan struct{}),
	}
	registry.logs[requestID] = subscription
	commands := state.logCommands
	done := state.done
	registry.mu.Unlock()

	protobufTargets := make([]*agentpb.LogTarget, 0, len(ownedTargets))
	for _, target := range ownedTargets {
		protobufTargets = append(protobufTargets, &agentpb.LogTarget{
			Runtime:     proto.Clone(target.Runtime).(*agentpb.ServiceObservationTarget),
			ServiceName: target.ServiceName,
		})
	}
	command := logCommand{
		message: &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_LogSubscribe{LogSubscribe: &agentpb.LogSubscribe{
				RequestId: requestID, Targets: protobufTargets, Tail: tail, Follow: follow,
				InitialCredit: maximumQueuedLogEvents,
			}},
		},
		result: make(chan error, 1),
	}
	select {
	case <-ctx.Done():
		registry.dropLog(requestID)
		return nil, ctx.Err()
	case <-done:
		registry.dropLog(requestID)
		return nil, errs.New(errs.KindStorageUnavailable, "Agent log session ended before delivery")
	case commands <- command:
	}
	delivery := make(chan error)
	abandoned := make(chan struct{})
	go registry.observeLogSubscribe(ctx, subscription, command.result, delivery, abandoned)
	select {
	case <-ctx.Done():
		close(abandoned)
		return nil, ctx.Err()
	case err := <-delivery:
		if err != nil {
			return nil, err
		}
	}
	select {
	case <-ctx.Done():
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		registry.CancelLogs(cleanup, requestID)
		cancel()
		return nil, ctx.Err()
	case err := <-subscription.ready:
		if err != nil {
			return nil, err
		}
		return subscription, nil
	}
}

func (registry *Registry) selectedLogAgentLocked(selected LogAgent) *sessionState {
	state := registry.agents[selected.AgentID]
	if !registry.observationSessionCurrentLocked(selected.AgentID, state) || !state.readyReported ||
		state.workExecutor.HostID != selected.HostID || state.workExecutor.AgentID != selected.AgentID ||
		!registry.auxiliaryAllowedLocked(selected.AgentID, state) {
		return nil
	}
	if selected.EnrollmentGeneration == 0 && state.remotePeer == nil {
		return state
	}
	if selected.EnrollmentGeneration == 0 || state.remotePeer == nil || state.remotePeer.initial.HostRevision <= 0 {
		return nil
	}
	enrolled := state.remotePeer.initial.Identity
	if enrolled.HostID != selected.HostID || enrolled.AgentID != selected.AgentID ||
		enrolled.Generation != selected.EnrollmentGeneration || state.generation != selected.EnrollmentGeneration {
		return nil
	}
	return state
}

func (registry *Registry) observeLogSubscribe(
	ctx context.Context,
	subscription *LogSubscription,
	result <-chan error,
	delivery chan<- error,
	abandoned <-chan struct{},
) {
	select {
	case err := <-result:
		registry.finishObservedLogSubscribe(ctx, subscription, err, delivery, abandoned)
	case <-subscription.state.done:
		select {
		case delivery <- errs.New(errs.KindStorageUnavailable, "Agent log session ended during delivery"):
		case <-abandoned:
		}
	case <-abandoned:
		select {
		case err := <-result:
			if err == nil {
				registry.cancelDeliveredLog(ctx, subscription.ID)
			}
		case <-subscription.state.done:
		}
	}
}

func (registry *Registry) finishObservedLogSubscribe(
	ctx context.Context,
	subscription *LogSubscription,
	err error,
	delivery chan<- error,
	abandoned <-chan struct{},
) {
	select {
	case delivery <- err:
	case <-abandoned:
		if err == nil {
			registry.cancelDeliveredLog(ctx, subscription.ID)
		}
	}
}

func (registry *Registry) CancelLogs(ctx context.Context, requestID string) {
	registry.mu.Lock()
	subscription := registry.logs[requestID]
	if subscription == nil {
		registry.mu.Unlock()
		return
	}
	start := !subscription.canceling
	if start {
		subscription.canceling = true
		subscription.finishLocked(nil)
	}
	cancelDone := subscription.cancelDone
	registry.mu.Unlock()
	if start {
		go registry.deliverLogCancel(subscription)
	}
	if ctx == nil {
		return
	}
	select {
	case <-ctx.Done():
	case <-cancelDone:
	}
}

func (registry *Registry) deliverLogCancel(subscription *LogSubscription) {
	command := logCommand{
		message: &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_LogCancel{LogCancel: &agentpb.LogCancel{RequestId: subscription.ID}},
		},
		result: make(chan error, 1),
	}
	select {
	case subscription.state.logCommands <- command:
	case <-subscription.state.done:
		return
	}
	select {
	case err := <-command.result:
		if err == nil {
			registry.completeLogCancellation(subscription)
		}
	case <-subscription.state.done:
	}
}

func (registry *Registry) completeLogCancellation(subscription *LogSubscription) {
	registry.mu.Lock()
	if registry.logs[subscription.ID] == subscription {
		delete(registry.logs, subscription.ID)
	}
	subscription.completeCancellationLocked()
	registry.mu.Unlock()
}

func (session *Session) RecordLogReady(ready *agentpb.LogReady) error {
	if ready == nil || ready.GetRequestId() == "" {
		return errs.New(errs.KindValidationFailed, "Agent LogReady is invalid")
	}
	session.registry.mu.Lock()
	defer session.registry.mu.Unlock()
	subscription := session.registry.logs[ready.GetRequestId()]
	if subscription == nil {
		return nil
	}
	if subscription.canceling {
		return nil
	}
	if subscription.state != session.state || subscription.closed || subscription.isReady {
		return errs.New(errs.KindStateConflict, "Agent LogReady does not match an active subscription")
	}
	subscription.isReady = true
	subscription.ready <- nil
	return nil
}

func (session *Session) RecordLogEvent(event *agentpb.LogEvent) (bool, error) {
	if event == nil || event.GetRequestId() == "" || event.GetTimestamp() == nil ||
		event.GetTimestamp().CheckValid() != nil || len(event.GetLine()) > maximumPublicLogLine ||
		ids.Validate(ids.KindEnvironment, event.GetEnvironmentId()) != nil ||
		ids.Validate(ids.KindService, event.GetServiceId()) != nil ||
		(event.GetReleaseId() != "" && ids.Validate(ids.KindDeployment, event.GetReleaseId()) != nil) || event.GetServiceName() == "" ||
		event.GetContainerId() == "" || event.GetContainerName() == "" ||
		!utf8.ValidString(event.GetServiceName()) || !utf8.ValidString(event.GetContainerId()) ||
		!utf8.ValidString(event.GetContainerName()) || !utf8.ValidString(event.GetLine()) ||
		(event.GetSlot() != agentpb.LogSlot_LOG_SLOT_BLUE &&
			event.GetSlot() != agentpb.LogSlot_LOG_SLOT_GREEN &&
			event.GetSlot() != agentpb.LogSlot_LOG_SLOT_ROLLING &&
			event.GetSlot() != agentpb.LogSlot_LOG_SLOT_SINGLETON) ||
		(event.GetStream() != agentpb.LogStream_LOG_STREAM_STDOUT &&
			event.GetStream() != agentpb.LogStream_LOG_STREAM_STDERR) {
		return false, errs.New(errs.KindValidationFailed, "Agent LogEvent is invalid")
	}
	session.registry.mu.Lock()
	defer session.registry.mu.Unlock()
	subscription := session.registry.logs[event.GetRequestId()]
	if subscription == nil {
		return false, nil
	}
	if subscription.canceling {
		return false, nil
	}
	if subscription.state != session.state || subscription.closed || !subscription.isReady {
		return false, errs.New(errs.KindStateConflict, "Agent LogEvent does not match a ready subscription")
	}
	if !subscription.accepts(event) {
		return false, errs.New(errs.KindStateConflict, "Agent LogEvent is outside the fixed subscription sources")
	}
	owned := proto.Clone(event).(*agentpb.LogEvent)
	select {
	case subscription.events <- owned:
		return false, nil
	default:
		subscription.canceling = true
		subscription.finishLocked(nil)
		return true, nil
	}
}

func (session *Session) RecordLogCancelDelivered(requestID string) error {
	session.registry.mu.Lock()
	defer session.registry.mu.Unlock()
	subscription := session.registry.logs[requestID]
	if subscription == nil {
		return nil
	}
	if subscription.state != session.state || !subscription.canceling {
		return errs.New(errs.KindStateConflict, "Log cancellation does not match an active canceling subscription")
	}
	delete(session.registry.logs, requestID)
	subscription.completeCancellationLocked()
	return nil
}

func (session *Session) RecordLogEnd(end *agentpb.LogEnd) error {
	if end == nil || end.GetRequestId() == "" || !validLogEndReason(end.GetReason()) {
		return errs.New(errs.KindValidationFailed, "Agent LogEnd is invalid")
	}
	session.registry.mu.Lock()
	defer session.registry.mu.Unlock()
	subscription := session.registry.logs[end.GetRequestId()]
	if subscription == nil {
		return nil
	}
	if subscription.canceling {
		delete(session.registry.logs, subscription.ID)
		subscription.completeCancellationLocked()
		return nil
	}
	if subscription.state != session.state || subscription.closed {
		return errs.New(errs.KindStateConflict, "Agent LogEnd does not match an active subscription")
	}
	delete(session.registry.logs, subscription.ID)
	var err error
	if !subscription.isReady {
		switch end.GetReason() {
		case agentpb.LogEndReason_LOG_END_REASON_AVAILABILITY_FAILED:
			err = errs.New(errs.KindStorageUnavailable, "Agent could not initialize log sources")
		case agentpb.LogEndReason_LOG_END_REASON_SOURCE_FAILED:
			err = errs.New(errs.KindInternal, "Agent rejected log source state")
		default:
			err = errs.New(errs.KindInternal, "Agent ended logs before source readiness")
		}
	}
	subscription.finishLocked(err)
	return nil
}

func validLogEndReason(reason agentpb.LogEndReason) bool {
	switch reason {
	case agentpb.LogEndReason_LOG_END_REASON_COMPLETE,
		agentpb.LogEndReason_LOG_END_REASON_CANCELLED,
		agentpb.LogEndReason_LOG_END_REASON_AVAILABILITY_FAILED,
		agentpb.LogEndReason_LOG_END_REASON_SOURCE_FAILED:
		return true
	default:
		return false
	}
}

func (registry *Registry) failLogsLocked(state *sessionState, err error) {
	for requestID, subscription := range registry.logs {
		if subscription.state == state {
			delete(registry.logs, requestID)
			subscription.finishLocked(err)
			if subscription.canceling {
				subscription.completeCancellationLocked()
			}
		}
	}
}

func (subscription *LogSubscription) finishLocked(err error) {
	if subscription.closed {
		return
	}
	subscription.closed = true
	if !subscription.isReady {
		subscription.ready <- err
	}
	close(subscription.events)
}

func (subscription *LogSubscription) completeCancellationLocked() {
	if subscription.cancelComplete {
		return
	}
	subscription.cancelComplete = true
	close(subscription.cancelDone)
}

func (subscription *LogSubscription) accepts(event *agentpb.LogEvent) bool {
	for _, target := range subscription.targets {
		if event.GetEnvironmentId() == target.Runtime.EnvironmentId &&
			event.GetServiceId() == target.Runtime.ServiceId &&
			event.GetServiceName() == target.ServiceName &&
			event.GetReleaseId() == target.Runtime.ReleaseId {
			return true
		}
	}
	return false
}

func (registry *Registry) dropLog(requestID string) {
	registry.mu.Lock()
	if subscription := registry.logs[requestID]; subscription != nil {
		delete(registry.logs, requestID)
		subscription.finishLocked(nil)
		if subscription.canceling {
			subscription.completeCancellationLocked()
		}
	}
	registry.mu.Unlock()
}

func (registry *Registry) cancelDeliveredLog(ctx context.Context, requestID string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	registry.CancelLogs(cleanup, requestID)
}

func newLogRequestID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}
