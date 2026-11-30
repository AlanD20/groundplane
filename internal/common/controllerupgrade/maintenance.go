package controllerupgrade

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type MaintenancePhase string

const (
	MaintenanceArmed     MaintenancePhase = "armed"
	MaintenanceIsolated  MaintenancePhase = "isolated"
	MaintenanceRepairing MaintenancePhase = "repairing"
	MaintenanceRestoring MaintenancePhase = "restoring"
	MaintenanceRestored  MaintenancePhase = "restored"
)

func (phase MaintenancePhase) CanAdvance(next MaintenancePhase) bool {
	switch phase {
	case MaintenanceArmed:
		return next == MaintenanceIsolated || next == MaintenanceRestoring
	case MaintenanceIsolated:
		return next == MaintenanceRepairing || next == MaintenanceRestoring
	case MaintenanceRepairing:
		return next == MaintenanceRestoring
	case MaintenanceRestoring:
		return next == MaintenanceRestored
	default:
		return false
	}
}

// MaintenanceJournal records a local maintenance selection separately from a
// native update. Its phase grants no Agent work and cannot settle an attempt.
type MaintenanceJournal struct {
	Schema            uint8                 `json:"schema"`
	OperationID       string                `json:"operation_id"`
	Phase             MaintenancePhase      `json:"phase"`
	BootID            string                `json:"boot_id"`
	StartedAt         time.Time             `json:"started_at"`
	Deadline          time.Time             `json:"deadline"`
	Predecessor       Digest                `json:"predecessor"`
	NativeJournal     Digest                `json:"native_journal"`
	RepairRelease     Digest                `json:"repair_release"`
	ReadRevision      int64                 `json:"read_revision"`
	ExpiredAssignment workexecution.Attempt `json:"expired_assignment"`
}

func (journal MaintenanceJournal) Validate() error {
	switch journal.Phase {
	case MaintenanceArmed, MaintenanceIsolated, MaintenanceRepairing, MaintenanceRestoring, MaintenanceRestored:
	default:
		return errs.New(errs.KindValidationFailed, "Controller maintenance phase is invalid")
	}
	_, startOffset := journal.StartedAt.Zone()
	_, deadlineOffset := journal.Deadline.Zone()
	attempt := journal.ExpiredAssignment
	if journal.Schema != 1 || ids.Validate(ids.KindOperation, journal.OperationID) != nil ||
		!ValidBootID(journal.BootID) ||
		journal.ReadRevision <= 0 || !journal.Predecessor.Valid() || !journal.NativeJournal.Valid() ||
		!journal.RepairRelease.Valid() || journal.StartedAt.IsZero() || startOffset != 0 || deadlineOffset != 0 ||
		!journal.Deadline.After(journal.StartedAt) ||
		journal.Deadline.Sub(journal.StartedAt) > TaskTimeoutSeconds*time.Second ||
		attempt.Validate() != nil || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Direction != workexecution.Recovery || attempt.StartedAt != nil || attempt.FinishedAt != nil ||
		attempt.Deadline.After(journal.StartedAt) {
		return errs.New(errs.KindValidationFailed, "Controller maintenance journal is invalid")
	}
	return nil
}

func (journal MaintenanceJournal) SameOperation(other MaintenanceJournal) bool {
	return journal.Schema == other.Schema && journal.OperationID == other.OperationID &&
		journal.BootID == other.BootID &&
		journal.StartedAt.Equal(other.StartedAt) &&
		journal.Deadline.Equal(other.Deadline) &&
		journal.Predecessor == other.Predecessor &&
		journal.NativeJournal == other.NativeJournal &&
		journal.RepairRelease == other.RepairRelease &&
		journal.ReadRevision == other.ReadRevision &&
		workexecution.SameAssignment(journal.ExpiredAssignment, other.ExpiredAssignment)
}
