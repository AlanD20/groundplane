package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type observationCommand struct {
	executorGeneration uint64
	hostID             string
	process            [16]byte
	request            *agentpb.ObserveServices
	ctx                context.Context
	result             chan observationReply
	released           chan struct{}
}

type observationReply struct {
	result *agentpb.ServiceObservationResult
	err    error
}

// ObserveServices captures one authenticated connection, never retries, and
// returns only machine evidence. Serving-source and freshness checks belong to
// the caller; this exchange neither creates Tasks nor claims public health.
func (r *Registry) ObserveServices(
	ctx context.Context, agentID string, targets []*agentpb.ServiceObservationTarget,
) (*agentpb.ServiceObservationResult, error) {
	return r.observeServices(ctx, agentID, 0, [16]byte{}, targets, nil)
}

// ObserveServicesForProcess requires the same authenticated Agent process
// selected alongside the authoritative Host and Release records.
func (r *Registry) ObserveServicesForProcess(
	ctx context.Context, agentID string, executorGeneration uint64, process [16]byte,
	targets []*agentpb.ServiceObservationTarget,
) (*agentpb.ServiceObservationResult, error) {
	if executorGeneration == 0 || process == [16]byte{} {
		return nil, errs.New(errs.KindValidationFailed, "service observation requires a captured Agent process")
	}
	return r.observeServices(ctx, agentID, executorGeneration, process, targets, nil)
}

func (r *Registry) observeServices(
	ctx context.Context, agentID string, executorGeneration uint64, process [16]byte,
	targets []*agentpb.ServiceObservationTarget, ingress *agentpb.ObservePublicIngress,
) (*agentpb.ServiceObservationResult, error) {
	return r.observeServiceRequest(ctx, agentID, "", "", executorGeneration, process,
		&agentpb.ObserveServices{Targets: targets, PublicIngress: ingress})
}

func (r *Registry) observeServiceRequest(
	ctx context.Context, agentID, hostID, volumeRoot string, executorGeneration uint64, process [16]byte,
	request *agentpb.ObserveServices,
) (*agentpb.ServiceObservationResult, error) {
	if ctx == nil || r == nil || request == nil {
		return nil, errs.New(errs.KindInternal, "service observation context and registry are required")
	}
	catalog := request.GetPostgresRecoveryCatalog() != nil
	backingPredecessor := catalog || request.GetManagedPostgresRestorePredecessor() != nil
	ctx, cancel := context.WithTimeout(ctx, serviceobservation.RequestTimeout(request))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	request.RequestId = ids.NewULID()
	if err := serviceobservation.ValidateRequest(request); err != nil {
		return nil, err
	}
	targets, ingress := request.Targets, request.PublicIngress
	if backingPredecessor && hostID == "" {
		return nil, errs.New(errs.KindValidationFailed, "PostgreSQL predecessor observation requires the captured Host")
	}
	if (backingPredecessor || len(targets) == 1 && serviceobservation.BackingGenerationProbe(targets[0]) != nil) &&
		(executorGeneration == 0 || process == [16]byte{}) {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Backing Service generation observation requires a captured Agent process",
		)
	}
	r.mu.Lock()
	state := r.agents[agentID]
	for {
		if err := ctx.Err(); err != nil {
			r.mu.Unlock()
			return nil, err
		}
		if !r.observationSessionCurrentLocked(agentID, state) ||
			!state.matchesObservation(agentID, executorGeneration, process, ingress) ||
			hostID != "" && state.workExecutor.HostID != hostID {
			r.mu.Unlock()
			return nil, observationUnavailable()
		}
		if !r.auxiliaryAllowedLocked(agentID, state) {
			r.mu.Unlock()
			return nil, auxiliaryPaused()
		}
		active := state.activeObservation
		if active == nil {
			break
		}
		// Other views can observe the same Agent concurrently. Wait inside the
		// original deadline and keep the original authenticated session fence.
		r.mu.Unlock()
		select {
		case <-active.released:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-state.done:
			return nil, observationUnavailable()
		}
		r.mu.Lock()
	}
	remote := state.remotePeer
	recheckRemote := ingress != nil || backingPredecessor && remote != nil
	catalogReader, catalogExecutor := r.catalogArtifacts, state.workExecutor
	catalogRecipient := state.processAuthentication.PostgresCatalogRecipient
	command := &observationCommand{
		ctx: ctx, request: proto.CloneOf(request), executorGeneration: executorGeneration, hostID: hostID, process: process,
		result: make(chan observationReply, 1), released: make(chan struct{}),
	}
	state.activeObservation = command
	r.mu.Unlock()
	defer func() {
		cancel()
		r.mu.Lock()
		if state.activeObservation == command {
			state.activeObservation = nil
		}
		close(command.released)
		r.mu.Unlock()
	}()
	if recheckRemote {
		if _, err := remote.current(ctx); err != nil {
			return nil, observationUnavailable()
		}
	}
	if catalog && catalogReader != nil {
		protected, err := sealPostgresCatalogDelivery(
			ctx,
			catalogReader,
			catalogExecutor,
			process,
			catalogRecipient,
			volumeRoot,
			request,
		)
		if err != nil {
			return nil, err
		}
		if recheckRemote {
			if _, err := remote.current(ctx); err != nil {
				return nil, observationUnavailable()
			}
		}
		r.mu.Lock()
		if !r.observationCurrentLocked(agentID, state, command) || !r.auxiliaryAllowedLocked(agentID, state) {
			r.mu.Unlock()
			return nil, observationUnavailable()
		}
		command.request = protected
		r.mu.Unlock()
	}
	select {
	case state.observationCommands <- command:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-state.done:
		return nil, observationUnavailable()
	}
	select {
	case reply := <-command.result:
		r.mu.Lock()
		current := r.observationCurrentLocked(agentID, state, command) &&
			(!backingPredecessor || r.auxiliaryAllowedLocked(agentID, state))
		r.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !current {
			return nil, observationUnavailable()
		}
		if recheckRemote && reply.err == nil {
			if _, err := remote.current(ctx); err != nil {
				return nil, observationUnavailable()
			}
			r.mu.Lock()
			current = r.observationCurrentLocked(agentID, state, command) && r.auxiliaryAllowedLocked(agentID, state)
			r.mu.Unlock()
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !current {
				return nil, observationUnavailable()
			}
		}
		return reply.result, reply.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-state.done:
		return nil, observationUnavailable()
	}
}

func observationUnavailable() error {
	return errs.New(errs.KindStorageUnavailable, "agent service observation is unavailable")
}

func (s *Session) observationCommandCurrent(ctx context.Context, command *observationCommand) bool {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	return ctx.Err() == nil && s.registry.observationCurrentLocked(s.agentID, s.state, command)
}

func (s *Session) acceptObservationResult(ctx context.Context, message *agentpb.AgentMessage) {
	s.registry.mu.Lock()
	active := s.state.activeObservation
	result := message.GetServiceObservationResult()
	if ctx.Err() != nil || !s.registry.observationCurrentLocked(s.agentID, s.state, active) || result == nil ||
		result.RequestId != active.request.RequestId {
		s.registry.mu.Unlock()
		return
	}
	request := active.request
	s.registry.mu.Unlock()
	var err error
	if proto.Size(message) > serviceobservation.ResultEnvelopeLimit(request) ||
		len(message.ProtoReflect().GetUnknown()) != 0 {
		err = errs.New(errs.KindValidationFailed, "invalid service observation envelope")
	} else {
		err = serviceobservation.ValidateResult(request, result)
	}
	reply := observationReply{err: err}
	if err == nil {
		reply.result = proto.CloneOf(result)
	}
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	if ctx.Err() != nil || !s.registry.observationCurrentLocked(s.agentID, s.state, active) ||
		active.request != request {
		return
	}
	select {
	case active.result <- reply:
	default:
	}
}

// observationExchange belongs only to the stream loop. A retired read is
// cancelled on the same ordered stream before a replacement can be sent.
type observationExchange struct{ active *observationCommand }

func (exchange *observationExchange) done() <-chan struct{} {
	if exchange.active == nil {
		return nil
	}
	return exchange.active.ctx.Done()
}

func (exchange *observationExchange) cancel(ctx context.Context, stream agentpb.AgentChannel_ConnectServer) error {
	if exchange.active == nil {
		return nil
	}
	requestID := exchange.active.request.RequestId
	exchange.active = nil
	if err := ctx.Err(); err != nil {
		return err
	}
	return stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_CancelServiceObservation{
		CancelServiceObservation: &agentpb.CancelServiceObservation{RequestId: requestID},
	}})
}

func (exchange *observationExchange) send(
	ctx context.Context, stream agentpb.AgentChannel_ConnectServer, session *Session, command *observationCommand,
) error {
	if !session.observationCommandCurrent(ctx, command) {
		return nil
	}
	if err := exchange.cancel(ctx, stream); err != nil {
		return err
	}
	if !session.observationCommandCurrent(ctx, command) {
		return nil
	}
	if err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ObserveServices{
		ObserveServices: command.request,
	}}); err != nil {
		return err
	}
	exchange.active = command
	return nil
}
