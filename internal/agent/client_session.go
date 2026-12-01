package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/containerterminal"
	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/attachexecution"
	"github.com/AlanD20/groundplane/internal/common/backupconfigtransfer"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (c *Client) runSession(
	ctx context.Context,
	token *[agentprotocol.RawTokenBytes]byte,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, nil
	}
	if err := c.requireNativeExecutors(); err != nil {
		return false, err
	}
	if err := c.processOwnership.Check(); err != nil {
		return false, err
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.workJournal == nil {
		return false, errs.New(errs.KindInternal, "native work journal is not configured")
	}
	native := newNativeExchange(streamCtx, c.workJournal)
	native.remote = c.remoteHostID != ""
	defer native.close()
	stream, connection, err := c.connect(streamCtx, c.socketPath)
	if err != nil {
		return agentChannelTransportResult(ctx, err, "agent: connect to Controller", false)
	}
	defer func() {
		// Best effort: stream teardown cannot supersede the primary Run result.
		_ = stream.CloseSend()
		// Best effort: connection teardown cannot supersede the primary Run result.
		_ = connection.Close()
	}()

	var authToken []byte
	if c.remoteHostID == "" {
		authToken = append([]byte(nil), token[:]...)
	}
	authenticate := &agentpb.Authenticate{
		AgentId: c.agentID, Token: authToken,
		ExecutionPlanSchema: executionplan.SchemaVersion,
		ChannelSchema:       agentprotocol.SchemaVersion,
		ProcessGeneration:   append([]byte(nil), c.processGeneration[:]...),
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_Authenticate{Authenticate: authenticate}}
	if err := stream.Send(message); err != nil {
		clear(authToken)
		authenticate.Token = nil
		return agentChannelTransportResult(ctx, err, "agent: send authentication", false)
	}
	clear(authToken)
	authenticate.Token = nil

	initial, err := stream.Recv()
	if err != nil {
		return agentChannelTransportResult(ctx, err, "agent: receive initial configuration", false)
	}
	config := initial.GetConfigUpdate().GetAgentConfig()
	if config == nil {
		return false, errs.New(errs.KindInternal, "agent: Controller did not send configuration first")
	}
	if !validRuntimeConfig(config) {
		return false, errs.New(errs.KindInternal, "agent: Controller sent invalid initial configuration")
	}
	registered, err := stream.Recv()
	if err != nil {
		return agentChannelTransportResult(ctx, err, "agent: receive executor registration", false)
	}
	registration := registered.GetWorkExecutorRegistration()
	if c.remoteHostID != "" && registration.GetHostId() != c.remoteHostID {
		return false, errs.New(errs.KindStateConflict, "Controller executor registration differs from this Agent Host")
	}
	if err := native.bindExecutor(registration, c.agentID, c.processGeneration); err != nil {
		return false, err
	}
	native.ingressFailureDiagnostics = supportsIngressFailureDiagnostics(stream)
	if err := c.replayWorkJournal(streamCtx, stream); err != nil {
		return agentChannelTransportResult(ctx, err, "agent: replay retained native results", false)
	}

	pullInterval := time.Duration(config.PullIntervalSeconds) * time.Second
	config = proto.Clone(config).(*agentpb.AgentConfig)
	staging, err := c.openStaging(streamCtx, c.stagingJournal)
	if err != nil {
		if streamCtx.Err() != nil {
			return agentChannelTransportResult(ctx, streamCtx.Err(), "agent: open Backup staging", false)
		}
		// Preserve staging on disk for explicit recovery. Its failure must not
		// disable unrelated typed host work or manufacture an empty inventory.
		c.logger.Error(
			"agent: Backup staging unavailable; staging-dependent work remains blocked until staging is reconciled",
			"error",
			err,
		)
		staging = nil
	}
	c.staging = staging
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		if closeErr := staging.close(closeCtx); closeErr != nil {
			c.logger.Error("agent: close Backup staging", "error", closeErr)
		}
		c.staging = nil
	}()
	releases, err := c.openExecutionWorkers(streamCtx, config, native)
	if err != nil {
		return false, err
	}
	defer func() {
		if releases != nil {
			releases.close()
		}
		c.executionWorkers = nil
	}()
	stream = c.withManagedGitProof(streamCtx, stream, connection)
	if err := c.sendReady(stream); err != nil {
		return agentChannelTransportResult(ctx, err, "agent: send readiness", false)
	}
	if staging != nil {
		if err := stream.Send(
			&agentpb.AgentMessage{
				Payload: &agentpb.AgentMessage_BackupStagingInventory{
					BackupStagingInventory: proto.CloneOf(staging.inventory),
				},
			},
		); err != nil {
			return agentChannelTransportResult(ctx, err, "agent: send startup staging inventory", false)
		}
	}

	ticker := time.NewTicker(pullInterval)
	defer ticker.Stop()
	received := make(chan receiveResult, 1)
	images := newImageSession(streamCtx, c.images)
	defer images.close()
	monitoring := newMonitoringSession(c.monitoring)
	defer monitoring.Close()
	observations := newObservationSession(hostServiceObserver{service: c.observer, ingress: c.ingressObservation})
	defer observations.Close()
	backingAccess := newBackingAccessSession(c.backingAccess)
	defer backingAccess.Close()
	dnsChecks := newDNSCheckSession(c.dnsChecks)
	defer dnsChecks.close()
	edgeChecks := newEdgeCheckSession(c.edgeChecks)
	defer edgeChecks.close()
	terminals := containerterminal.New(streamCtx, c.containerTerminals)
	defer terminals.Close()
	receiveNext(streamCtx, stream, received)
	for {
		// Reopen staging only after native workers have drained and joined.
		if staging != nil && staging.reinspect.Load() &&
			c.availableWorkCapacity() == int(runtimeConcurrency(config).Capacity()) {
			return true, nil
		}
		event := nextSessionEvent(
			ctx,
			observations,
			monitoring,
			images,
			backingAccess,
			dnsChecks,
			edgeChecks,
			received,
			c.logs.Outputs(),
			ticker.C,
			native.outgoing,
			releases.outputs,
			terminals.Outputs(),
		)
		switch event.kind {
		case sessionNativeResult:
			if err := releases.consume(event.nativeResult); err != nil {
				return false, err
			}
			if event.nativeResult.err != nil {
				return false, event.nativeResult.err
			}
			if err := c.sendReady(stream); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send readiness after Release completion", false)
			}
		case sessionNative:
			err := stream.Send(event.native)
			backupconfigtransfer.ClearFrame(event.native.GetBackupConfigTransfer())
			if err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send native work request", false)
			}
		case sessionEnded:
			return false, nil
		case sessionMonitoring, sessionObservation:
			if err := deliverTelemetryEvent(streamCtx, stream, event, observations, monitoring); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send runtime telemetry", false)
			}
		case sessionBackingAccess:
			if err := backingAccess.Close(); err != nil {
				return false, err
			}
			if err := sendBackingAccess(streamCtx, stream, event.backingAccess); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send Backing access result", false)
			}
		case sessionDNSCheck:
			dnsChecks.close()
			if err := sendDNSCheck(streamCtx, stream, event.dnsCheck); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send DNS check result", false)
			}
		case sessionEdgeCheck:
			edgeChecks.close()
			if err := sendEdgeCheck(streamCtx, stream, event.edgeCheck); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send Tunnel check result", false)
			}
		case sessionImage:
			if received, err := images.deliver(stream, event.image); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: deliver workload image result", received)
			}
		case sessionReadiness:
			if remote, leaf := dueRemoteCertificateRenewal(connection, c.logger); remote != nil &&
				localExecutionQuiescent(
					streamCtx,
					releases,
					c.processOwnership,
					images,
					observations,
					monitoring,
					backingAccess,
					dnsChecks,
					edgeChecks,
					terminals,
					c.executionQuiescence,
				) && remote.rotate(streamCtx, leaf, c.logger) {
				return true, nil // Reconnect at idle to confirm the durable replacement.
			}
			if err := c.sendReady(stream); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send readiness", false)
			}
		case sessionReceived:
			result := event.received
			if result.err != nil {
				return agentChannelTransportResult(ctx, result.err, "agent: receive Controller message", true)
			}
			if err := c.processOwnership.Check(); err != nil {
				return false, err
			}
			if handled, err := c.handleExecutionQuiescence(
				streamCtx,
				stream,
				result.message,
				releases,
				c.processOwnership,
				images,
				observations,
				monitoring,
				backingAccess,
				dnsChecks,
				edgeChecks,
				terminals,
			); handled {
				if err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if transfer := result.message.GetBackupWorkSecretTransfer(); transfer != nil {
				if err := native.acceptBackupSecrets(streamCtx, transfer); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if handled, err := native.acceptBackupConfig(streamCtx, result.message); handled {
				if err != nil {
					return false, err
				}
				continue
			}
			if handled, err := native.accept(result.message); handled {
				if err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetAttachRecoveryAssignment(); assignment != nil {
				err := releases.submitAttachRecovery(assignment, c.availableWorkCapacity())
				attachexecution.ClearRecoveryAssignment(assignment)
				if err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetAttachProvisionRecoveryAssignment(); assignment != nil {
				if err := releases.submitProvisionRecovery(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetAttachProvisionAssignment(); assignment != nil {
				err := releases.submitAttachProvision(assignment, c.availableWorkCapacity())
				attachexecution.ClearProvision(assignment.Provision)
				if err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetAttachRemovalAssignment(); assignment != nil {
				err := releases.submitAttachRemoval(assignment, c.availableWorkCapacity())
				attachexecution.ClearRemoval(assignment.Removal)
				if err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetEntryConfigurationWorkAssignment(); assignment != nil {
				if err := releases.submitEntry(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetComponentWorkAssignment(); assignment != nil {
				if err := releases.submitComponent(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetResolverWorkAssignment(); assignment != nil {
				if err := releases.submitResolver(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetBackingProvisionAssignment(); assignment != nil {
				if err := releases.submitBacking(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetNetworkWorkAssignment(); assignment != nil {
				if err := releases.submitNetwork(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetServiceRemovalRecoveryAssignment(); assignment != nil {
				if err := releases.submitRemovalRecovery(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetBackupWorkAssignment(); assignment != nil {
				if staging == nil || !staging.ready || staging.reinspect.Load() {
					return false, errs.New(errs.KindStateConflict, "Backup assignment requires reconciled staging")
				}
				if err := releases.submitBackup(assignment, c.availableWorkCapacity(), staging.runtime); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetBackupRecoveryAssignment(); assignment != nil {
				if staging == nil || !staging.ready || staging.reinspect.Load() {
					return false, errs.New(errs.KindStateConflict, "Backup recovery requires reconciled staging")
				}
				if err := releases.submitBackupRecovery(
					assignment,
					c.availableWorkCapacity(),
					staging.runtime,
				); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetServiceLifecycleAssignment(); assignment != nil {
				if err := releases.submitLifecycle(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetVolumeWorkAssignment(); assignment != nil {
				if err := releases.submitVolume(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}

			if assignment := result.message.GetEnvironmentProvisionAssignment(); assignment != nil {
				if err := releases.submitEnvironmentProvision(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetPublicIngressAssignment(); assignment != nil {
				if err := releases.submitPublicIngress(assignment, c.availableWorkCapacity(), native); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetRemoteImageAssignment(); assignment != nil {
				if err := releases.submitRemoteImage(assignment, c.availableWorkCapacity(), native,
					assignment.GetManagedGit() != nil && sessionManagedGitReady(stream)); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetPrivateOriginAssignment(); assignment != nil {
				if err := releases.submitPrivateOrigin(assignment, c.availableWorkCapacity(), native); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetEnvironmentRemovalAssignment(); assignment != nil {
				if err := releases.submitEnvironmentRemoval(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetScriptWorkAssignment(); assignment != nil {
				if err := releases.submitScript(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetScriptRecoveryAssignment(); assignment != nil {
				if err := releases.submitScriptRecovery(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if cancellation := result.message.GetWorkCancel(); cancellation != nil {
				if err := releases.cancelAttempt(cancellation); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetReleaseWorkAssignment(); assignment != nil {
				if err := releases.submit(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if assignment := result.message.GetReleaseRecoveryAssignment(); assignment != nil {
				if err := releases.submitRecovery(assignment, c.availableWorkCapacity()); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if handled, err := c.handleBackupStagingDelivery(streamCtx, stream, result.message); handled {
				if err != nil {
					return agentChannelTransportResult(ctx, err, "agent: startup staging delivery", false)
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if handled, err := backingAccess.handle(streamCtx, stream, result.message); handled {
				if err != nil {
					return agentChannelTransportResult(ctx, err, "agent: receive Backing access check", true)
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if handled, err := dnsChecks.handle(streamCtx, stream, result.message); handled {
				if err != nil {
					return agentChannelTransportResult(ctx, err, "agent: receive DNS check", false)
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if handled, err := edgeChecks.handle(streamCtx, stream, result.message); handled {
				if err != nil {
					return agentChannelTransportResult(ctx, err, "agent: receive Tunnel check", false)
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if handled, err := handleTelemetryRead(
				streamCtx,
				stream,
				result.message,
				observations,
				monitoring,
			); handled {
				if err != nil {
					return agentChannelTransportResult(ctx, err, "agent: receive runtime telemetry", true)
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if request := result.message.GetResolveWorkloadImages(); request != nil {
				if proto.Size(result.message) > workloadimage.MaximumEnvelopeBytes ||
					len(result.message.ProtoReflect().GetUnknown()) != 0 {
					return false, errs.New(errs.KindValidationFailed, "agent: invalid image request envelope")
				}
				if err := images.start(request); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if update := result.message.GetConfigUpdate(); update != nil {
				next := update.GetAgentConfig()
				if !validRuntimeConfig(next) {
					return false, errs.New(errs.KindInternal, "agent: Controller sent invalid live configuration")
				}
				if c.availableWorkCapacity() != int(runtimeConcurrency(config).Capacity()) {
					return false, errs.New(
						errs.KindStateConflict,
						"agent: live configuration arrived before native executions drained",
					)
				}
				releases.close()
				config = proto.Clone(next).(*agentpb.AgentConfig)
				releases, err = c.openExecutionWorkers(streamCtx, config, native)
				if err != nil {
					return false, err
				}
				pullInterval = time.Duration(config.PullIntervalSeconds) * time.Second
				ticker.Reset(pullInterval)
				receiveNext(streamCtx, stream, received)
				if err := c.sendReady(stream); err != nil {
					return agentChannelTransportResult(
						ctx,
						err,
						"agent: send readiness after configuration update",
						false,
					)
				}
				continue
			}

			if request := result.message.GetContainerTerminalOpen(); request != nil {
				if err := terminals.Open(request); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			if control := result.message.GetContainerTerminalControl(); control != nil {
				if err := terminals.Control(control); err != nil {
					return false, err
				}
				receiveNext(streamCtx, stream, received)
				continue
			}
			shutdown, err := c.handleControllerMessage(streamCtx, result.message)
			if err != nil {
				return false, err
			}
			if shutdown {
				return false, nil
			}
			receiveNext(streamCtx, stream, received)
		case sessionLog:
			if err := stream.Send(event.log); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send log message", false)
			}
		case sessionTerminal:
			if err := stream.Send(event.terminal); err != nil {
				return agentChannelTransportResult(ctx, err, "agent: send container terminal message", false)
			}
		}
	}
}
