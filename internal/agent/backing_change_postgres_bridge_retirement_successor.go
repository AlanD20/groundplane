package agent

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// A readiness report from another worker can deliver the next phase before
// this worker consumes its acknowledgment and frees its slot. Its output
// requests readiness again, so let the Controller redeliver the exact successor.
func followsActivePostgresBridgeAttachObservation(
	active, next *agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
) bool {
	if active == nil {
		return false
	}
	previous, err := executionplan.OpenPostgresReplicationBridgeRetirementDelivery(active, scope.Replacement)
	if err != nil {
		return false
	}
	if start := interruptedReplicationServingStart(previous); start != nil &&
		(start.VerifyServing != nil || start.OriginalRetirement != nil) {
		return followsActivePostgresServingRecovery(previous, scope, next)
	}
	if before := previous.WriterFenceRecovery; before != nil {
		after := scope.WriterFenceRecovery
		if after == nil {
			return false
		}
		switch {
		case before.Attached != nil || after.Attached != nil:
			if !advanceActiveWriterAttachment(before, after, scope, active.GetScope()) {
				return false
			}
		case before.DisconnectRetry != nil || after.DisconnectRetry != nil:
			if !advanceActiveWriterDisconnectRetry(before, after, scope) {
				return false
			}
		case before.IsolationRevision == 0 && after.IsolationRevision > 0:
			if !advanceActiveWriterIsolation(before, after, scope.Forward, scope.Replacement) {
				return false
			}
		case after.VerifyFinalData != nil:
			if !advanceActiveWriterRecoveryToVerify(&previous, scope) {
				return false
			}
		default:
			if !advanceActiveWriterRecovery(before, after) {
				return false
			}
		}
		successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
		return err == nil && proto.Equal(successor, next)
	}
	if previous.ProtectedSourceRecovery != nil {
		if after := scope.ProtectedSourceRecovery; after == nil && scope.SeedRecovery != nil {
			sql := previous.ProtectedSourceRecovery.SQLRecovery
			if sql == nil || sql.Reload == nil || sql.Reload.RoleRetirement == nil ||
				sql.Reload.RoleRetirement.TLSRetirement == nil {
				return false
			}
			if scope.ProtectedSourceTLSRetiredRevision <= sql.Reload.RoleRetirement.TLSRetirement.RoleRetiredRevision {
				return false
			}
			previous.ProtectedSourceTLSRetiredRevision = scope.ProtectedSourceTLSRetiredRevision
			previous.ProtectedSourceTLSRetiredEvidence = scope.ProtectedSourceTLSRetiredEvidence
			previous.ProtectedSourceRecovery = nil
			successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
			return err == nil && proto.Equal(successor, next)
		}
		if !advanceActivePostgresProtectedSourceRecovery(&previous, scope) {
			return false
		}
		successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
		return err == nil && proto.Equal(successor, next)
	}
	if previous.WALRecovery != nil {
		if scope.WALRecovery == nil || previous.WALRecovery.UndoObservationRevision != 0 ||
			scope.WALRecovery.UndoObservationRevision == 0 {
			return false
		}
		previous.WALRecovery.UndoObservationRevision = scope.WALRecovery.UndoObservationRevision
		successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
		return err == nil && proto.Equal(successor, next)
	}
	if wal := scope.WALRecovery; wal != nil && previous.CreatedRevision != 0 && previous.AttachRecovery == nil &&
		wal.BridgeRetiredRevision > previous.CreatedRevision && wal.UndoObservationRevision == 0 {
		previous.Create = backingchange.PostgresReplicationPrivateBridgeGrant{}
		previous.Created, previous.CreatedRevision = backingchange.PostgresReplicationCreatedPrivateBridge{}, 0
		previous.WALRecovery = wal
		successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
		return err == nil && proto.Equal(successor, next)
	}
	if previous.AttachRecovery == nil {
		return false
	}
	if previous.SeedRecovery != nil {
		if !advanceActivePostgresSeedRecovery(&previous, scope) {
			return false
		}
	} else if seed := scope.SeedRecovery; seed != nil && seed.StageSlotAbsenceRevision != 0 {
		if previous.SlotRecovery == nil || seed.StageHelperRemovedRevision != previous.SeedHelperRetiredRevision ||
			previous.SlotRetirement != nil && seed.StageSlotAbsenceRevision <= previous.SlotRetirement.Revision {
			return false
		}
		previous.SlotRetirement, previous.SeedRecovery = nil, seed
		previous.SeedHelperRetiredRevision = 0
	} else if previous.SeedHelperSlotReceiptEvidence != (workexecution.Input{}) {
		if scope.SeedHelperRetiredRevision <= previous.SlotRecovery.ReceiptRevision {
			return false
		}
		previous.SeedHelperSlotReceiptEvidence = workexecution.Input{}
		previous.SeedHelperRetiredRevision = scope.SeedHelperRetiredRevision
	} else if previous.SeedStageSlotAbsenceRevision != 0 {
		if scope.AttachRecovery == nil || scope.SlotRecovery != nil || scope.DetachRecovery != nil {
			return false
		}
		previous.SlotRecovery, previous.SlotRetirement, previous.SeedStageSlotAbsenceRevision = nil, nil, 0
		previous.SeedHelperRetiredRevision = 0
	} else if scope.SeedStageSlotAbsenceRevision != 0 {
		if previous.SlotRecovery == nil ||
			previous.SlotRetirement != nil && scope.SeedStageSlotAbsenceRevision <= previous.SlotRetirement.Revision {
			return false
		}
		previous.SlotRetirement = nil
		previous.SeedStageSlotAbsenceRevision = scope.SeedStageSlotAbsenceRevision
	} else if scope.SlotRetirement != nil {
		if previous.SlotRecovery == nil || previous.SlotRetirement != nil {
			return false
		}
		previous.SlotRetirement = scope.SlotRetirement
	} else if scope.DetachRecovery != nil {
		if previous.DetachRecovery != nil {
			return false
		}
		previous.DetachRecovery = scope.DetachRecovery
	} else {
		if scope.AttachRecovery != nil {
			return false
		}
		previous.AttachRecovery, previous.DetachRecovery = nil, nil
	}
	successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
	return err == nil && proto.Equal(successor, next)
}

func advanceActivePrivatePromotion(before, after *executionplan.PostgresReplicationBeforeEnableScope) bool {
	if after == nil || after.Promotion == nil {
		return false
	}
	if before.Promotion == nil {
		before.Promotion = after.Promotion
		return true
	}
	if next := after.Promotion.Shutdown; next != nil {
		if prior := before.Promotion.Shutdown; prior != nil {
			if next.Storage != nil {
				return advanceActiveStorageTransfer(prior, next)
			}
			if prior.Grant != nil || next.Grant == nil {
				return false
			}
			prior.Grant = next.Grant
			return true
		}
		if before.Promotion.Grant == nil {
			before.Promotion.Grant = after.Promotion.Grant
		}
		before.Promotion.Shutdown = next
		return true
	}
	if before.Promotion.Grant != nil || after.Promotion.Grant == nil {
		return false
	}
	before.Promotion.Grant = after.Promotion.Grant
	return true
}

func advanceActiveStorageTransfer(before, after *executionplan.PostgresReplicationInterruptedShutdownScope) bool {
	if before.Storage == nil {
		if before.Grant == nil {
			before.Grant = after.Grant
		}
		before.Storage = after.Storage
		return true
	}
	if next := after.Storage.Create; next != nil {
		if prior := before.Storage.Create; prior != nil {
			if next.Start != nil {
				return advanceActiveServingStart(prior, next)
			}
			if prior.Grant != nil || next.Grant == nil {
				return false
			}
			prior.Grant = next.Grant
			return true
		}
		if before.Storage.Grant == nil {
			before.Storage.Grant = after.Storage.Grant
		}
		before.Storage.Create = next
		return true
	}
	if before.Storage.Grant != nil || after.Storage.Grant == nil {
		return false
	}
	before.Storage.Grant = after.Storage.Grant
	return true
}

func advanceActiveServingStart(before, after *executionplan.PostgresReplicationInterruptedCreateScope) bool {
	if before.Start == nil {
		if before.Grant == nil {
			before.Grant = after.Grant
		}
		before.Start = after.Start
		return true
	}
	if before.Start.Grant != nil || after.Start.Grant == nil {
		return false
	}
	before.Start.Grant = after.Start.Grant
	return true
}

func advanceActivePostgresProtectedSourceRecovery(previous *executionplan.PostgresReplicationBridgeRetirementScope,
	next executionplan.PostgresReplicationBridgeRetirementScope,
) bool {
	if next.ProtectedSourceRecovery == nil {
		return false
	}
	if before, after := previous.ProtectedSourceRecovery.Standby, next.ProtectedSourceRecovery.Standby; before != nil ||
		after != nil {
		if before != nil && after == nil && before.Removal != nil && before.Removal.Access != nil {
			access := before.Removal.Access
			predecessor := access.RemovedRevision
			if access.Retry != nil {
				predecessor = access.Retry.PriorGrant.Revision
			}
			if next.StandbyAccessRetiredRevision <= predecessor ||
				next.ProtectedSourceRecovery.FileUndo != nil || next.ProtectedSourceRecovery.SQLRecovery != nil {
				return false
			}
			previous.ProtectedSourceRecovery.Standby = nil
			previous.StandbyAccessRetiredRevision = next.StandbyAccessRetiredRevision
			previous.StandbyAccessRetiredEvidence = next.StandbyAccessRetiredEvidence
			return true
		}
		if before == nil || after == nil {
			return false
		}
		if before.Removal != nil {
			old, current := before.Removal, after.Removal
			if current == nil || old.Revision != current.Revision ||
				old.Evidence != current.Evidence {
				return false
			}
			if old.Access != nil {
				return current.Access != nil && old.Observation.Equal(current.Observation) &&
					advanceActiveStandbyAccessRetry(old.Access, current.Access)
			}
			if !sameStandbyCustody(old.Observation, current.Observation) ||
				current.Access == nil && !advancesStandbyRetry(
					old.Observation, current.Observation, old.Retry != nil, current.Retry != nil,
				) || current.Access != nil && current.Access.RemovedRevision <= old.Revision {
				return false
			}
			before.Removal = current
			return true
		}
		if after.Removal != nil && after.Removal.Access != nil {
			return false
		}
		if after.Removal != nil {
			if before.Stop != nil && (after.Removal.Revision <= before.Stop.Revision ||
				after.Removal.Observation.State != backingchange.PostgresReplicationStandbyExited ||
				after.Removal.Observation.ContainerID != before.Stop.Observation.ContainerID ||
				!after.Removal.Observation.StartedAt.Equal(before.Stop.Observation.StartedAt)) {
				return false
			}
			before.Stop, before.Removal = nil, after.Removal
			return true
		}
		if after.Stop == nil {
			return false
		}
		if old, current := before.Stop, after.Stop; old != nil &&
			(old.Revision != current.Revision || old.Evidence != current.Evidence ||
				!sameStandbyCustody(old.Observation, current.Observation) ||
				!advancesStandbyRetry(old.Observation, current.Observation, old.Retry != nil, current.Retry != nil)) {
			return false
		}
		before.Stop = after.Stop
		return true
	}
	if next.ProtectedSourceRecovery.FileUndo == nil {
		return false
	}
	old, current := previous.ProtectedSourceRecovery.FileUndo, next.ProtectedSourceRecovery.FileUndo
	if next.ProtectedSourceRecovery.SQLRecovery != nil {
		beforeSQL, afterSQL := previous.ProtectedSourceRecovery.SQLRecovery, next.ProtectedSourceRecovery.SQLRecovery
		if beforeSQL != nil {
			if beforeSQL.Reload != nil && afterSQL.Reload != nil {
				if advanceActivePostgresProtectedSourceReloadRecovery(beforeSQL, afterSQL.Reload) {
					return true
				}

				beforeRole, afterRole := beforeSQL.Reload.RoleRetirement, afterSQL.Reload.RoleRetirement
				if beforeRole != nil && afterRole != nil {
					if beforeRole.TLSRetirement != nil && afterRole.TLSRetirement != nil {
						return advanceActivePostgresProtectedSourceTLSRecovery(
							beforeRole.TLSRetirement,
							afterRole.TLSRetirement,
						)
					}
					if beforeRole.Recovery != nil || afterRole.Recovery != nil {
						return advanceActivePostgresProtectedSourceRoleRecovery(beforeSQL.Reload, afterRole)
					}
					if beforeRole.TLSRetirement != nil || afterRole.TLSRetirement == nil {
						return false
					}
					beforeRole.TLSRetirement = afterRole.TLSRetirement
					return true
				}
				if beforeRole != nil || afterRole == nil || afterRole.TLSRetirement != nil {
					return false
				}
				beforeSQL.Reload.RoleRetirement = afterSQL.Reload.RoleRetirement
				return true
			}
			if beforeSQL.Reload != nil || afterSQL.Reload == nil || afterSQL.Reload.RoleRetirement != nil {
				return false
			}
			beforeSQL.Reload = afterSQL.Reload
			return true
		}
		if afterSQL.Reload != nil || old == nil ||
			old.Observation != current.Observation || old.Revision != current.Revision || old.Evidence != current.Evidence {
			return false
		}
		old.Continuation = nil
		previous.ProtectedSourceRecovery.SQLRecovery = next.ProtectedSourceRecovery.SQLRecovery
		return true
	}
	if old == nil {
		previous.ProtectedSourceRecovery.FileUndo = current
		return current.Continuation == nil
	}
	before, after := old.Continuation, current.Continuation
	if after == nil {
		return false
	}
	if before == nil {
		old.Continuation = after
		return after.Previous == nil && after.Observation == nil
	}
	if before.Observation == nil && after.Observation != nil {
		before.Observation, before.ObservationRevision = after.Observation, after.ObservationRevision
		before.ObservationEvidence = after.ObservationEvidence
		return true
	}
	if before.Observation != nil && after.Observation == nil && after.Previous != nil &&
		after.Previous.Observation == *before.Observation && after.Previous.ObservationRevision == before.ObservationRevision {
		old.Continuation = after
		return true
	}
	return false
}

func advanceActiveStandbyAccessRetry(before, after *executionplan.PostgresReplicationStandbyAccessRetirement) bool {
	if before.Retry == nil && after.Retry == nil {
		return false
	}
	if before.Retry != nil && after.Retry != nil &&
		(after.Retry.PriorGrant.Retry == nil ||
			after.Retry.PriorGrant.Retry.PreviousGrantRevision != before.Retry.PriorGrant.Revision) {
		return false
	}
	before.Retry = after.Retry
	return true
}

func sameStandbyCustody(before, after backingchange.PostgresReplicationStandbyRecoveryObservation) bool {
	after.ObservedAt = before.ObservedAt
	return before.Equal(after)
}

func advancesStandbyRetry(before, after backingchange.PostgresReplicationStandbyRecoveryObservation,
	priorRetry, nextRetry bool,
) bool {
	if priorRetry {
		return after.ObservedAt.After(before.ObservedAt)
	}
	return nextRetry && after.ObservedAt.Equal(before.ObservedAt)
}

func advanceActivePostgresProtectedSourceTLSRecovery(
	before, after *executionplan.PostgresReplicationProtectedSourceTLSRetirement,
) bool {
	current, next := before.Recovery, after.Recovery
	if next == nil {
		return false
	}
	if current == nil {
		if next.Observation != nil {
			return false
		}
		before.Recovery = next
		return true
	}
	if current.Observation == nil && next.Observation != nil {
		current.Observation, current.ObservationRevision = next.Observation, next.ObservationRevision
		current.ObservationEvidence = next.ObservationEvidence
		return true
	}
	if current.Observation == nil || next.Observation != nil || next.PriorGrant.Retry == nil ||
		*next.PriorGrant.Retry != *current.Observation || next.PriorGrant.RetryRevision != current.ObservationRevision ||
		next.PriorGrant.RetryEvidence != current.ObservationEvidence {
		return false
	}
	before.Recovery = next
	return true
}

func advanceActivePostgresProtectedSourceRoleRecovery(before *executionplan.PostgresReplicationProtectedSourceReload,
	after *executionplan.PostgresReplicationProtectedSourceRoleRetirement,
) bool {
	role := before.RoleRetirement
	current, next := role.Recovery, after.Recovery
	if role.TLSRetirement != nil {
		return false
	}
	if current == nil {
		if next == nil || next.Observation != nil {
			return false
		}
		role.Recovery = next
		return true
	}
	if next != nil && current.Observation == nil && next.Observation != nil {
		current.Observation, current.ObservationRevision = next.Observation, next.ObservationRevision
		current.ObservationEvidence = next.ObservationEvidence
		return true
	}
	if current.Observation == nil && after.TLSRetirement != nil {
		if after.TLSRetirement.RoleGrant != current.PriorGrant ||
			after.TLSRetirement.RoleRetirementEvidence != current.PriorEvidence {
			return false
		}
		before.RoleRetirement = after
		return true
	}
	if current.Observation == nil || (next == nil && after.TLSRetirement == nil) ||
		next != nil && next.Observation != nil {
		return false
	}
	grant := current.PriorGrant
	if next != nil {
		grant = next.PriorGrant
	} else {
		grant = after.TLSRetirement.RoleGrant
	}
	if grant.RecoveryObservation != *current.Observation || grant.RecoveryRevision != current.ObservationRevision ||
		grant.RecoveryEvidence != current.ObservationEvidence {
		return false
	}
	before.RoleRetirement = after
	return true
}

func advanceActivePostgresProtectedSourceReloadRecovery(
	before *executionplan.PostgresReplicationProtectedSourceSQLRecovery,
	after *executionplan.PostgresReplicationProtectedSourceReload,
) bool {
	current, next := before.Reload.Recovery, after.Recovery
	if before.Reload.RoleRetirement != nil {
		return false
	}
	if current == nil {
		if next == nil || next.Observation != nil {
			return false
		}
		before.Reload.Recovery = next
		return true
	}
	if next != nil && current.Observation == nil && next.Observation != nil {
		current.Observation, current.ObservationRevision = next.Observation, next.ObservationRevision
		current.ObservationEvidence = next.ObservationEvidence
		return true
	}
	if current.Observation == nil && after.RoleRetirement != nil {
		if after.RoleRetirement.ReloadGrant != current.PriorGrant ||
			after.RoleRetirement.ReloadEvidence != current.PriorEvidence {
			return false
		}
		before.Reload = after
		return true
	}
	if current.Observation == nil || (next == nil && after.RoleRetirement == nil) ||
		next != nil && next.Observation != nil {
		return false
	}
	grant := current.PriorGrant
	if next != nil {
		grant = next.PriorGrant
	} else {
		grant = after.RoleRetirement.ReloadGrant
	}
	if grant.Observation != current.Observation.Observation ||
		grant.ObservationRevision != current.ObservationRevision ||
		grant.ObservationEvidence != current.ObservationEvidence {
		return false
	}
	before.Reload = after
	return true
}

func advanceActivePostgresSeedRecovery(previous *executionplan.PostgresReplicationBridgeRetirementScope,
	next executionplan.PostgresReplicationBridgeRetirementScope,
) bool {
	seed, nextSeed := previous.SeedRecovery, next.SeedRecovery
	if nextSeed == nil {
		if seed.StageSlotAbsenceRevision != 0 {
			if next.AttachRecovery == nil || next.SlotRecovery != nil || next.DetachRecovery != nil {
				return false
			}
			previous.SeedRecovery, previous.SlotRecovery = nil, nil
			return true
		}
		if seed.RemovalCustodyRevision == 0 || next.SeedHelperRetiredRevision <= seed.RemovalCustodyRevision ||
			next.SlotRetirement != nil || next.SeedStageSlotAbsenceRevision != 0 {
			return false
		}
		previous.SeedRecovery = nil
		previous.SeedHelperRetiredRevision = next.SeedHelperRetiredRevision
		return true
	}
	if seed.RemovalCustodyRevision != 0 {
		return false
	}
	if nextSeed.RemovalCustodyRevision > max(seed.LaunchRevision, seed.StopObservationRevision) {
		seed.StopObservationRevision = 0
		seed.RemovalCustodyRevision = nextSeed.RemovalCustodyRevision
		return true
	}
	if seed.StopObservationRevision == 0 && nextSeed.StopObservationRevision > seed.LaunchRevision {
		seed.StopObservationRevision = nextSeed.StopObservationRevision
		return true
	}
	return false
}
