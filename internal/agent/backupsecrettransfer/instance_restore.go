package backupsecrettransfer

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type instanceRestoreSecretSource struct {
	plan    backingchange.Plan
	effect  backingchange.Effect
	encoded []byte
}

// RegisterInstanceRestore registers only the transient slots of an authenticated
// candidate grant. The dispatcher must validate the committed grant before
// registering and release the attempt when the grant is no longer active.
func (inbox *WorkInbox) RegisterInstanceRestore(wire *agentpb.WorkAttemptIdentity, identity workexecution.Identity,
	plan backingchange.Plan, effect backingchange.Effect, encoded []byte,
) error {
	if inbox == nil {
		return errs.New(errs.KindInternal, "Backup credential inbox is unavailable")
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire, identity)
	if err != nil {
		return err
	}
	_, purposes, err := executionplan.OpenBackingInstanceRestoreSecretSource(attempt, plan, effect, encoded)
	if err != nil {
		return err
	}
	if !time.Now().Before(attempt.Deadline) {
		return errs.New(errs.KindStateConflict, "Backup credential attempt has expired")
	}
	selected := make(map[agentpb.BackupSecretSlotPurpose]*workSecretSlot, len(purposes))
	for _, purpose := range purposes {
		selected[purpose] = &workSecretSlot{ready: make(chan struct{})}
	}
	reference := *plan.RestoreArtifact
	plan.RestoreArtifact = &reference
	if plan.PriorRuntime != nil {
		prior := *plan.PriorRuntime
		plan.PriorRuntime = &prior
	}
	if plan.PriorAbsence != nil {
		absence := *plan.PriorAbsence
		plan.PriorAbsence = &absence
	}
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	if _, found := inbox.attempts[attempt.ID]; found {
		return errs.New(errs.KindStateConflict, "Backup credential attempt is already registered")
	}
	inbox.attempts[attempt.ID] = &workSecrets{
		instance: &instanceRestoreSecretSource{plan: plan, effect: effect, encoded: append([]byte(nil), encoded...)},
		attempt:  proto.CloneOf(wire), identity: identity, deadline: attempt.Deadline,
		slots: map[uint32]map[agentpb.BackupSecretSlotPurpose]*workSecretSlot{0: selected},
	}
	return nil
}
