package agentchannel

import (
	"context"
	"errors"
	"io"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (s *Server) Connect(stream agentpb.AgentChannel_ConnectServer) error {
	return s.connect(stream, nil)
}

func (s *Server) connect(stream agentpb.AgentChannel_ConnectServer, remote *remoteSession) error {
	if s.auth == nil && remote == nil {
		return status.Error(codes.Internal, "agent channel is not configured")
	}

	first, err := stream.Recv()
	if err != nil {
		return unauthenticated()
	}
	tokenLength := tokenSize
	if remote != nil {
		tokenLength = 0
	}
	authenticate, token, err := validateChannelAuthenticate(first, tokenLength)
	if err != nil {
		return unauthenticated()
	}
	defer clear(token[:])
	defer clear(authenticate.Token)

	authorization, configuration, authErr := s.authorizeChannel(stream.Context(), authenticate.AgentId, token, remote)
	if authErr != nil {
		return unauthenticated()
	}
	if authorization.Config == nil {
		return status.Error(codes.Internal, "agent configuration is not available")
	}
	if authorization.Generation == 0 {
		return status.Error(codes.Internal, "agent authorization generation is not available")
	}
	if authorization.Config.PullIntervalSeconds <= 0 ||
		agentConcurrency(authorization.Config).Validate() != nil {
		return status.Error(codes.Internal, "agent configuration is invalid")
	}
	authorization.Config = proto.Clone(authorization.Config).(*agentpb.AgentConfig)

	session, err := s.sessions.Open(
		stream.Context(),
		authenticate.AgentId,
		authorization.Generation,
	)
	if err != nil {
		return status.Error(codes.FailedPrecondition, "agent session is not current")
	}
	defer session.Close()
	session.remote = remote
	if err := session.RecordProcessAuthentication(authenticate); err != nil {
		return status.Error(codes.FailedPrecondition, "agent session authentication is not current")
	}
	registration, err := s.registerWorkProcess(
		session.ctx,
		session,
		authorization.Generation,
		authorization.Config,
	)
	if err != nil {
		return taskStoreStatus(err)
	}
	workDelivered := make(map[string]string, agentConcurrency(authorization.Config).Capacity())

	if err := s.sendChannelStartup(stream, authorization.Config, registration, remote != nil); err != nil {
		return err
	}
	payloads := newAssignmentPayloadDelivery(session.ctx, int32(agentConcurrency(authorization.Config).Capacity()))
	defer payloads.close()
	received := make(chan agentReceiveResult, 1)
	go s.receiveAgentMessages(stream, session, received)
	observations := &observationExchange{}
	monitoring := &monitoringExchange{}
	backingAccess := &backingAccessExchange{}
	dnsChecks := &dnsCheckExchange{}
	edgeChecks := &edgeCheckExchange{}
	staging := &backupStagingSession{}
	journalReplayComplete := false
	var reportedReadiness workdispatch.AgentReadiness
	journalReplayReports := 0
	controlBurst := 0
	for {
		event := nextConnectEvent(
			session,
			observations,
			monitoring,
			backingAccess,
			dnsChecks,
			edgeChecks,
			received,
			payloads,
			controlBurst,
		)
		controlBurst = min(controlBurst+1, maximumControlBurst)
		switch event.kind {
		case connectEnded:
			return nil
		case connectPayloadFailed:
			return taskStoreStatus(event.err)
		case connectPayloadFrame:
			controlBurst = 0
			if err := payloads.deliver(stream, event.frame); err != nil {
				return taskStoreStatus(err)
			}
		case connectMonitoringExpired:
			if err := monitoring.cancel(session.ctx, stream); err != nil {
				return err
			}
		case connectMonitoringCommand:
			if err := monitoring.send(session.ctx, stream, session, event.monitoring); err != nil {
				return err
			}
		case connectObservationExpired:
			if err := observations.cancel(session.ctx, stream); err != nil {
				return err
			}
		case connectObservationCommand:
			command := event.observation
			if err := observations.send(session.ctx, stream, session, command); err != nil {
				return err
			}
		case connectBackingAccessExpired:
			if err := backingAccess.cancel(session.ctx, stream); err != nil {
				return err
			}
		case connectBackingAccessCommand:
			if err := backingAccess.send(session.ctx, stream, session, event.backingAccess); err != nil {
				return err
			}
		case connectDNSCheckExpired:
			if err := dnsChecks.cancel(session.ctx, stream); err != nil {
				return err
			}
		case connectDNSCheckCommand:
			if err := dnsChecks.send(session.ctx, stream, session, event.dnsCheck); err != nil {
				return err
			}
		case connectEdgeCheckExpired:
			if err := edgeChecks.cancel(session.ctx, stream); err != nil {
				return err
			}
		case connectEdgeCheckCommand:
			if err := edgeChecks.send(session.ctx, stream, session, event.edgeCheck); err != nil {
				return err
			}
		case connectImageCommand:
			command := event.image
			if !session.imageCommandCurrent(command) {
				continue
			}
			if err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ResolveWorkloadImages{
				ResolveWorkloadImages: command.request,
			}}); err != nil {
				return err
			}
		case connectLogCommand:
			command := event.log
			if err := stream.Send(command.message); err != nil {
				command.result <- errs.New(errs.KindStorageUnavailable, "Agent log command delivery failed")
				return err
			}
			command.result <- nil
		case connectTerminalCommand:
			command := event.terminal
			if err := stream.Send(command.message); err != nil {
				command.result <- errs.New(errs.KindRequestUnavailable, "Agent terminal command delivery failed")
				return err
			}
			command.result <- nil
		case connectOperatorDiskCommand:
			if err := session.sendOperatorDiskCommand(stream, event.operatorDisk); err != nil {
				return err
			}
		case connectExecutionQuiescenceCommand:
			command := event.quiescence
			if !session.executionQuiescenceCommandCurrent(command) {
				continue
			}
			if err := stream.Send(&agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_CheckExecutionQuiescence{
					CheckExecutionQuiescence: command.request,
				},
			}); err != nil {
				return err
			}
		case connectDispatchWake:
			capacity, ready := session.dispatchCapacity()
			if !ready || capacity == 0 {
				continue
			}
			readiness := reportedReadiness
			readiness.Staging = readiness.Staging && staging.ready
			if err := s.dispatchWork(
				stream, session, authorization.Generation, capacity, authorization.Config, readiness, workDelivered, payloads,
			); err != nil {
				return taskStoreStatus(err)
			}
		case connectReceived:
			result := event.received
			if result.err != nil {
				if errors.Is(result.err, io.EOF) || errors.Is(result.err, context.Canceled) {
					return nil
				}
				return result.err
			}
			if result.message == nil {
				return status.Error(codes.InvalidArgument, "agent message is required")
			}
			if result.message.GetAuthenticate() != nil {
				return unauthenticated()
			}
			if request := result.message.GetWorkJournalReplayRequest(); request != nil {
				if journalReplayComplete || journalReplayReports >= 1024 && !request.Complete ||
					executionplan.RejectUnknown(result.message) != nil {
					return status.Error(
						codes.InvalidArgument,
						"startup result replay is complete, oversized or malformed",
					)
				}
				ack, err := s.replayWorkJournal(session.ctx, session, authorization.Generation, request)
				if err != nil {
					return taskStoreStatus(err)
				}
				if err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkJournalReplayAck{WorkJournalReplayAck: ack}}); err != nil {
					return err
				}
				journalReplayReports++
				journalReplayComplete = ack.Complete
				continue
			}
			if frame := result.message.GetBackupConfigTransfer(); frame != nil {
				if executionplan.RejectUnknown(result.message) != nil {
					clear(frame.GetValueChunk().GetContent())
					return status.Error(codes.InvalidArgument, "Config restore envelope is invalid")
				}
				err := payloads.acceptConfigRestoreFrame(frame)
				clear(frame.GetValueChunk().GetContent())
				if err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if credit := result.message.GetBackupConfigCredit(); credit != nil {
				if executionplan.RejectUnknown(result.message) != nil {
					return status.Error(codes.InvalidArgument, "Config credit envelope is invalid")
				}
				if err := payloads.acceptConfigCredit(credit); err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if frame := result.message.GetBackupVolumeManifestTransfer(); frame != nil {
				if executionplan.RejectUnknown(result.message) != nil {
					return status.Error(codes.InvalidArgument, "Volume manifest envelope is invalid")
				}
				if err := payloads.acceptVolumeManifestFrame(frame); err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if credit := result.message.GetBackupVolumeManifestAckCredit(); credit != nil {
				if executionplan.RejectUnknown(result.message) != nil {
					return status.Error(codes.InvalidArgument, "Volume manifest credit envelope is invalid")
				}
				if err := payloads.acceptVolumeManifestCredit(credit); err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if handled, err := s.handleBackupStagingDelivery(
				stream, session, authorization.Generation, result.message, staging,
			); handled {
				if err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if result.message.GetWorkloadImageResolutionResult() != nil {
				session.acceptImageResult(result.message)
				continue
			}
			if result.message.GetExecutionQuiescenceResult() != nil {
				session.acceptExecutionQuiescenceResult(result.message)
				continue
			}
			if result.message.GetEdgeConnectionResult() != nil {
				session.acceptEdgeCheckResult(result.message)
				if edgeChecks.active != nil &&
					result.message.GetEdgeConnectionResult().RequestId == edgeChecks.active.request.RequestId {
					edgeChecks.active = nil
				}
				continue
			}
			if result.message.GetDnsConnectionResult() != nil {
				session.acceptDNSCheckResult(result.message)
				if dnsChecks.active != nil &&
					result.message.GetDnsConnectionResult().RequestId == dnsChecks.active.request.RequestId {
					dnsChecks.active = nil
				}
				continue
			}
			if result.message.GetBackingAccessResult() != nil {
				session.acceptBackingAccessResult(result.message)
				if backingAccess.active != nil &&
					result.message.GetBackingAccessResult().RequestId == backingAccess.active.request.RequestId {
					backingAccess.active = nil
				}
				continue
			}
			if result.message.GetMonitoringSamplesResult() != nil {
				session.acceptMonitoringResult(session.ctx, result.message)
				if monitoring.active != nil &&
					result.message.GetMonitoringSamplesResult().RequestId == monitoring.active.request.RequestId {
					monitoring.active = nil
				}
				continue
			}
			if result.message.GetServiceObservationResult() != nil {
				session.acceptObservationResult(session.ctx, result.message)
				if observations.active != nil &&
					result.message.GetServiceObservationResult().RequestId == observations.active.request.RequestId {
					observations.active = nil
				}
				continue
			}
			if event := result.message.GetContainerTerminalEvent(); event != nil {
				if err := session.RecordContainerTerminal(event); err != nil {
					return status.Error(codes.InvalidArgument, "agent container terminal event is invalid")
				}
				continue
			}
			if result.message.GetOperatorRootDiskResult() != nil {
				if err := session.acceptOperatorRootDiskResult(result.message); err != nil {
					return status.Error(codes.InvalidArgument, "agent root filesystem result is invalid")
				}
				continue
			}
			if ready := result.message.GetLogReady(); ready != nil {
				if err := session.RecordLogReady(ready); err != nil {
					return status.Error(codes.InvalidArgument, "agent LogReady is invalid")
				}
				continue
			}
			if event := result.message.GetLogEvent(); event != nil {
				overflow, err := session.RecordLogEvent(event)
				if err != nil {
					return status.Error(codes.InvalidArgument, "agent LogEvent is invalid")
				}
				if overflow {
					if err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_LogCancel{
						LogCancel: &agentpb.LogCancel{RequestId: event.GetRequestId()},
					}}); err != nil {
						return err
					}
					if err := session.RecordLogCancelDelivered(event.GetRequestId()); err != nil {
						return status.Error(codes.Internal, "agent LogCancel delivery state is invalid")
					}
				}
				continue
			}
			if end := result.message.GetLogEnd(); end != nil {
				if err := session.RecordLogEnd(end); err != nil {
					return status.Error(codes.InvalidArgument, "agent LogEnd is invalid")
				}
				continue
			}

			if ready := result.message.GetReady(); ready != nil {
				if !journalReplayComplete {
					return status.Error(codes.FailedPrecondition, "startup result replay must complete before Ready")
				}
				if executionplan.RejectUnknown(ready) != nil || ready.StagingReady == nil {
					return status.Error(codes.InvalidArgument, "agent Ready staging state is invalid")
				}
				if err := validateReady(ready.Capacity, ready.Version); err != nil {
					return status.Error(codes.InvalidArgument, "agent Ready is invalid")
				}
				source, err := readyBuildProvenance(ready.GetSource())
				if err != nil {
					return status.Error(codes.InvalidArgument, "agent Ready build provenance is invalid")
				}
				if ready.Capacity > int32(agentConcurrency(authorization.Config).Capacity()) {
					return status.Error(
						codes.InvalidArgument,
						"agent Ready capacity exceeds configuration",
					)
				}
				if !staging.ready && ready.GetStagingReady() {
					return status.Error(codes.FailedPrecondition, "Agent startup staging is not reconciled")
				}
				reportedReadiness = workdispatch.AgentReadiness{
					Staging: ready.GetStagingReady(), PublicIngress: ready.GetPublicIngressReady(),
					RemoteImage:    ready.GetRemoteImageReady(),
					RemoteGitImage: remote != nil && ready.GetRemoteImageReady() && ready.GetRemoteGitImageReady(),
				}
				originReady, err := s.recordReadyWork(session, authorization.Generation, ready)
				if err != nil {
					return taskStoreStatus(err)
				}
				reportedReadiness.PrivateOrigin = originReady
				currentConfig, err := configuration(stream.Context())
				if err != nil {
					return taskStoreStatus(err)
				}
				if currentConfig == nil || currentConfig.PullIntervalSeconds <= 0 ||
					agentConcurrency(currentConfig).Validate() != nil {
					return status.Error(codes.Internal, "agent configuration is invalid")
				}
				configCurrent := proto.Equal(currentConfig, authorization.Config)
				managedGit := reportedReadiness.RemoteGitImage && configCurrent
				err = session.recordChannelReady(s.now(), ready, source, managedGit, currentConfig.PullIntervalSeconds)
				if err != nil {
					return status.Error(codes.FailedPrecondition, "agent session is not current")
				}
				session.recordOperatorDiskReady(ready.GetOperatorRootDiskReady() && configCurrent)
				if !configCurrent {
					// A config replacement drains under the old worker limit. The
					// Agent applies it only when every reservation has completed,
					// then advertises fresh capacity before dispatch resumes.
					if !session.invalidateReady() {
						return status.Error(codes.FailedPrecondition, "agent session is not current")
					}
					if ready.Capacity != int32(agentConcurrency(authorization.Config).Capacity()) ||
						!payloads.resize(int32(agentConcurrency(currentConfig).Capacity())) {
						continue
					}
					nextConfig := proto.Clone(currentConfig).(*agentpb.AgentConfig)
					if err := stream.Send(&agentpb.ControllerMessage{
						Payload: &agentpb.ControllerMessage_ConfigUpdate{
							ConfigUpdate: &agentpb.ConfigUpdate{
								AgentConfig: proto.Clone(nextConfig).(*agentpb.AgentConfig),
							},
						},
					}); err != nil {
						return err
					}
					authorization.Config = nextConfig
					continue
				}
				if err := s.dispatchWork(
					stream, session, authorization.Generation, ready.Capacity, authorization.Config, reportedReadiness,
					workDelivered, payloads,
				); err != nil {
					return taskStoreStatus(err)
				}
				continue
			}

			if request := result.message.GetWorkStartRequest(); request != nil {
				ack, err := s.startWork(session.ctx, session, authorization.Generation, request)
				if err != nil {
					return taskStoreStatus(err)
				}
				if err := stream.Send(ack); err != nil {
					return err
				}
				if err := payloads.startBackupPayloads(ack.GetWorkStartAck()); err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if handled, err := s.respondToTerminalOperation(stream, session, authorization.Generation, result.message); handled {
				if err != nil {
					return err
				}
				continue
			}

			if request := result.message.GetBackupWorkSecretRequest(); request != nil {
				if err := s.deliverBackupWorkSecrets(stream, session, authorization.Generation, request); err != nil {
					return taskStoreStatus(err)
				}
				continue
			}
			if handled, reply, err := s.nativeOperationReport(session, authorization.Generation, result.message); handled {
				if err != nil {
					return err
				}
				payloads.finishBackupPayloads(result.message)
				sendErr := stream.Send(reply)
				clearNativeOperationReply(reply)
				if sendErr != nil {
					return sendErr
				}
				continue
			}

			if request := result.message.GetReleaseEffectEvidenceRequest(); request != nil {
				if s.releaseCheckpoints == nil {
					return status.Error(codes.Internal, "Release evidence service is not configured")
				}
				identity, err := s.authenticatedWorkIdentity(session.ctx, session, authorization.Generation)
				if err != nil {
					return taskStoreStatus(err)
				}
				ack, err := s.releaseCheckpoints.PublishReleaseEffect(session.ctx, identity, request)
				if err != nil {
					return taskStoreStatus(err)
				}
				if err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ReleaseEffectEvidenceAck{ReleaseEffectEvidenceAck: ack}}); err != nil {
					return err
				}
				continue
			}
			if request := result.message.GetReleaseConfigurationRequest(); request != nil {
				if s.releaseCheckpoints == nil {
					return status.Error(codes.Internal, "Release configuration service is not configured")
				}
				identity, err := s.authenticatedWorkIdentity(session.ctx, session, authorization.Generation)
				if err != nil {
					return taskStoreStatus(err)
				}
				manifest, err := s.releaseCheckpoints.LoadReleaseConfiguration(session.ctx, identity, request)
				if err != nil {
					return taskStoreStatus(err)
				}
				if err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ReleaseConfigurationManifest{ReleaseConfigurationManifest: manifest}}); err != nil {
					return err
				}
				continue
			}
			if request := result.message.GetReleaseConfigurationFileRequest(); request != nil {
				if s.releaseCheckpoints == nil {
					return status.Error(codes.Internal, "Release configuration service is not configured")
				}
				identity, err := s.authenticatedWorkIdentity(session.ctx, session, authorization.Generation)
				if err != nil {
					return taskStoreStatus(err)
				}
				delivery, err := s.releaseCheckpoints.LoadReleaseConfigurationFile(session.ctx, identity, request)
				if err != nil {
					releaseexecution.ClearConfigurationDelivery(delivery)
					return taskStoreStatus(err)
				}
				err = stream.Send(
					&agentpb.ControllerMessage{
						Payload: &agentpb.ControllerMessage_ReleaseConfigurationFileDelivery{
							ReleaseConfigurationFileDelivery: delivery,
						},
					},
				)
				releaseexecution.ClearConfigurationDelivery(delivery)
				if err != nil {
					return err
				}
				continue
			}
			if request := result.message.GetReleaseHookRequest(); request != nil {
				if s.releaseCheckpoints == nil {
					return status.Error(codes.Internal, "Release hook service is not configured")
				}
				identity, err := s.authenticatedWorkIdentity(session.ctx, session, authorization.Generation)
				if err != nil {
					return taskStoreStatus(err)
				}
				delivery, err := s.releaseCheckpoints.LoadReleaseHook(session.ctx, identity, request)
				if err != nil {
					releaseexecution.ClearHookDelivery(delivery)
					return taskStoreStatus(err)
				}
				err = stream.Send(
					&agentpb.ControllerMessage{
						Payload: &agentpb.ControllerMessage_ReleaseHookDelivery{ReleaseHookDelivery: delivery},
					},
				)
				releaseexecution.ClearHookDelivery(delivery)
				if err != nil {
					return err
				}
				continue
			}

			if result.message.GetObservedState() != nil {
				return status.Error(
					codes.Unimplemented,
					"authenticated agent message is not implemented",
				)
			}
			return status.Error(codes.InvalidArgument, "authenticated agent message is empty")
		}
	}
}
