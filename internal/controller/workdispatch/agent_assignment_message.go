package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/attachexecution"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/environmentexecution"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/hierarchyexecution"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/resolverexecution"
	"github.com/AlanD20/groundplane/internal/common/scriptexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (delivery *AgentDeliveries) message(
	ctx context.Context,
	view workqueue.ResumeView,
) (*agentpb.ControllerMessage, error) {
	switch view.Work.Item.Item.Operation {
	case workexecution.PublicIngress:
		return delivery.publicIngressAssignment(ctx, view)
	case workexecution.RemoteImage:
		return delivery.remoteImageAssignment(ctx, view)
	case workexecution.PrivateOrigin:
		return delivery.privateOriginAssignment(ctx, view)
	case workexecution.BackingChange:
		return delivery.backingChangeAssignment(ctx, view)
	case workexecution.Resolver:
		assignment, err := delivery.resolvers.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		input, err := resolverexecution.DecodeAssignment(assignment, view.Attempt.Attempt.Executor)
		if err != nil || !workexecution.SameAssignment(input.Attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"DNS resolver delivery differs from its captured assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_ResolverWorkAssignment{
				ResolverWorkAssignment: assignment,
			},
		}, nil
	case workexecution.BackingProvision:
		assignment, err := delivery.backings.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		expected := view.Attempt.Attempt
		assigned, err := decodeBackingProvisionAttempt(assignment, expected)
		if err != nil || !workexecution.SameAssignment(assigned, expected) {
			return nil, errs.New(
				errs.KindStateConflict,
				"backing creation delivery differs from its captured assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingProvisionAssignment{
				BackingProvisionAssignment: assignment,
			},
		}, nil
	case workexecution.Environment:
		assignment, err := delivery.environments.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		input, err := environmentexecution.DecodeAssignment(
			assignment,
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(input.Attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Environment delivery differs from its captured assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_EnvironmentProvisionAssignment{
				EnvironmentProvisionAssignment: assignment,
			},
		}, nil
	case workexecution.Backup, workexecution.Restore, workexecution.BackupPrune:
		if view.Attempt.Attempt.Direction == workexecution.Recovery {
			assignment, err := delivery.backups.LoadRecoveryAssignment(ctx, view)
			if err != nil {
				return nil, err
			}
			owned, attempt, _, err := executionplan.OpenBackupRecoveryAssignment(
				assignment,
				view.Attempt.Attempt.Executor,
			)
			if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
				return nil, errs.New(
					errs.KindStateConflict,
					"Backup recovery delivery differs from its durable assignment",
				)
			}
			return &agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_BackupRecoveryAssignment{
					BackupRecoveryAssignment: owned,
				},
			}, nil
		}
		assignment, err := delivery.backups.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		owned, attempt, err := executionplan.OpenBackupWorkAssignment(
			assignment,
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Backup delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackupWorkAssignment{BackupWorkAssignment: owned},
		}, nil
	case workexecution.ServiceRemoval:
		return delivery.removalMessage(ctx, view)
	case workexecution.Attach:
		if view.Attempt.Attempt.Direction == workexecution.Recovery {
			assignment, err := delivery.attaches.LoadRecoveryAssignment(ctx, view)
			if err != nil {
				return nil, err
			}
			input, err := attachexecution.DecodeProvisionRecoveryAssignment(
				assignment,
				view.Attempt.Attempt.Executor,
			)
			if err != nil || !workexecution.SameAssignment(input.Attempt, view.Attempt.Attempt) {
				return nil, errs.New(
					errs.KindStateConflict,
					"Attach inspection delivery differs from its durable assignment",
				)
			}
			return &agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_AttachProvisionRecoveryAssignment{
					AttachProvisionRecoveryAssignment: assignment,
				},
			}, nil
		}
		assignment, err := delivery.attaches.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			attachexecution.ClearProvision(assignment.GetProvision())
			return nil, errs.New(
				errs.KindStateConflict,
				"Attach delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_AttachProvisionAssignment{
				AttachProvisionAssignment: assignment,
			},
		}, nil
	case workexecution.EntryConfiguration:
		assignment, err := delivery.entries.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Entry delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_EntryConfigurationWorkAssignment{
				EntryConfigurationWorkAssignment: assignment,
			},
		}, nil
	case workexecution.Component:
		assignment, err := delivery.components.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Component delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_ComponentWorkAssignment{
				ComponentWorkAssignment: assignment,
			},
		}, nil
	case workexecution.Network:
		assignment, err := delivery.networks.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Network delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_NetworkWorkAssignment{
				NetworkWorkAssignment: assignment,
			},
		}, nil
	case workexecution.ServiceLifecycle:
		assignment, err := delivery.lifecycles.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Service lifecycle delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_ServiceLifecycleAssignment{
				ServiceLifecycleAssignment: assignment,
			},
		}, nil
	case workexecution.Volume:
		assignment, err := delivery.volumes.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Volume delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_VolumeWorkAssignment{
				VolumeWorkAssignment: assignment,
			},
		}, nil
	case workexecution.Hierarchy, workexecution.Detach:
		var message *agentpb.ControllerMessage
		var err error
		if view.Work.Item.Item.Operation == workexecution.Detach {
			message, err = delivery.detaches.DetachAssignment(ctx, view)
		} else {
			message, err = delivery.hierarchy.HierarchyAssignment(ctx, view)
		}
		if err != nil {
			return nil, err
		}
		if message == nil {
			return nil, errs.New(errs.KindStateConflict, "removal delivery has no typed assignment")
		}
		var attempt workexecution.Attempt
		switch payload := message.Payload.(type) {
		case *agentpb.ControllerMessage_EnvironmentRemovalAssignment:
			if view.Work.Item.Item.Operation != workexecution.Hierarchy {
				return nil, errs.New(errs.KindStateConflict, "Detach cannot deliver Environment removal authority")
			}
			input, decodeErr := hierarchyexecution.DecodeEnvironmentAssignment(payload.EnvironmentRemovalAssignment, view.Attempt.Attempt.Executor)
			attempt, err = input.Attempt, decodeErr
		case *agentpb.ControllerMessage_AttachRemovalAssignment:
			input, decodeErr := attachexecution.DecodeRemovalAssignment(payload.AttachRemovalAssignment, view.Attempt.Attempt.Executor)
			attempt, err = input.Attempt, decodeErr
			attachexecution.ClearRemoval(input.Removal)
		case *agentpb.ControllerMessage_AttachRecoveryAssignment:
			input, decodeErr := attachexecution.DecodeRecoveryAssignment(payload.AttachRecoveryAssignment, view.Attempt.Attempt.Executor)
			attempt, err = input.Attempt, decodeErr
			attachexecution.ClearRecoveryInput(&input)
		default:
			err = errs.New(errs.KindStateConflict, "removal delivery uses an unsupported assignment")
		}
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			attachexecution.ClearRemoval(message.GetAttachRemovalAssignment().GetRemoval())
			attachexecution.ClearRecoveryAssignment(message.GetAttachRecoveryAssignment())
			return nil, errs.New(
				errs.KindStateConflict,
				"removal delivery differs from its durable assignment",
			)
		}
		return message, nil
	case workexecution.Script:
		if view.Attempt.Attempt.Direction == workexecution.Recovery {
			input, err := delivery.scripts.LoadRecoveryInput(ctx, view)
			if err != nil {
				return nil, err
			}
			if !workexecution.SameAssignment(input.Attempt, view.Attempt.Attempt) {
				return nil, errs.New(
					errs.KindStateConflict,
					"Script recovery delivery differs from its durable assignment",
				)
			}
			assignment, err := scriptexecution.EncodeRecoveryAssignment(input)
			if err != nil {
				return nil, err
			}
			return &agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_ScriptRecoveryAssignment{
					ScriptRecoveryAssignment: assignment,
				},
			}, nil
		}
		assignment, err := delivery.scripts.LoadWorkAssignment(ctx, view)
		if err != nil {
			workexecution.ClearScriptAssignment(assignment)
			return nil, err
		}
		attempt, err := workexecution.DecodeAgentAttempt(
			assignment.GetAttempt(),
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) ||
			attempt.Direction != workexecution.Forward {
			workexecution.ClearScriptAssignment(assignment)
			return nil, errs.New(
				errs.KindStateConflict,
				"Script delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_ScriptWorkAssignment{
				ScriptWorkAssignment: assignment,
			},
		}, nil
	case workexecution.ReleaseRestoration:
		input, err := delivery.restorations.LoadRecoveryInput(ctx, view)
		if err != nil {
			return nil, err
		}
		if input.Group == nil ||
			!workexecution.SameAssignment(input.Input.Attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Group restoration delivery differs from its durable assignment",
			)
		}
		assignment, err := releaseexecution.EncodeRecoveryAssignment(input)
		if err != nil {
			return nil, err
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_ReleaseRecoveryAssignment{
				ReleaseRecoveryAssignment: assignment,
			},
		}, nil
	case workexecution.Release:
		if view.Attempt.Attempt.Direction == workexecution.Recovery {
			input, err := delivery.releases.LoadRecoveryInput(ctx, view)
			if err != nil {
				return nil, err
			}
			if !workexecution.SameAssignment(input.Input.Attempt, view.Attempt.Attempt) {
				return nil, errs.New(
					errs.KindStateConflict,
					"Recovery delivery differs from its durable assignment",
				)
			}
			assignment, err := releaseexecution.EncodeRecoveryAssignment(input)
			if err != nil {
				return nil, err
			}
			return &agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_ReleaseRecoveryAssignment{
					ReleaseRecoveryAssignment: assignment,
				},
			}, nil
		}
		assignment, err := delivery.releases.LoadWorkAssignment(ctx, view)
		if err != nil {
			return nil, err
		}
		attempt, _, err := workexecution.DecodeReleaseDelivery(
			assignment,
			view.Attempt.Attempt.Executor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
			return nil, errs.New(
				errs.KindStateConflict,
				"Release delivery differs from its durable assignment",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_ReleaseWorkAssignment{
				ReleaseWorkAssignment: assignment,
			},
		}, nil
	default:
		return nil, errs.New(errs.KindStateConflict, "Agent operation has no native delivery owner")
	}
}

func decodeBackingProvisionAttempt(
	message *agentpb.BackingProvisionAssignment,
	expected workexecution.Attempt,
) (workexecution.Attempt, error) {
	if message.GetManagedPostgres() == nil {
		assignment, err := backingprovision.DecodeAssignment(message, expected.Executor)
		return assignment.Attempt, err
	}
	if expected.Direction == workexecution.Recovery {
		attempt, _, _, err := backingprovision.DecodeManagedPostgresRecoveryAssignment(message, expected.Executor)
		return attempt, err
	}
	attempt, _, err := backingprovision.DecodeManagedPostgresAssignment(message, expected.Executor)
	return attempt, err
}
