package controllerrelease

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

type maintenanceAgentReceipt struct {
	OperationID   string                   `json:"operation_id"`
	RepairRelease upgrade.Digest           `json:"repair_release"`
	Agent         upgrade.MaintenanceAgent `json:"agent"`
}

// RecordMaintenanceAgent must complete before sending any Docker Start request.
// A lost response can leave the Agent running after the worker exits, so the
// independent restorer needs this exact identity even when Start returns error.
func (store *Store) RecordMaintenanceAgent(
	ctx context.Context, operationID string, executing upgrade.Digest, agent upgrade.MaintenanceAgent,
) error {
	if err := agent.Validate(); err != nil {
		return err
	}
	if ids.Validate(ids.KindOperation, operationID) != nil || !executing.Valid() {
		return phaseConflict()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	plan, err := store.authorizeMaintenanceWorkerLocked(ctx, operationID, executing)
	if err != nil {
		return err
	}
	if agent.AgentID != plan.ExpiredAssignment.Executor.AgentID {
		return phaseConflict()
	}
	selected, found, err := store.Selected(ctx)
	if err != nil {
		return err
	}
	if !found || selected.Manifest.AgentImage != agent.Image || !store.liveMaintenance(plan) {
		return phaseConflict()
	}
	raw, err := json.Marshal(
		maintenanceAgentReceipt{OperationID: operationID, RepairRelease: plan.RepairRelease, Agent: agent},
	)
	if err != nil {
		return fileError(err)
	}
	sealed, err := jcs.Canonicalize(raw)
	if err != nil {
		return fileError(err)
	}
	if len(sealed) > maximumJournalBytes {
		return unsafeFile()
	}
	leaf := maintenanceAgentLeaf(operationID)
	if _, err := store.read(ctx, store.root, leaf, maximumJournalBytes); err == nil {
		// The previous writer may already have sent Docker Start. Existing
		// authority can only be consumed by restoration.
		return phaseConflict()
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := store.publishMaintenanceRecord(ctx, leaf, sealed); err != nil {
		return err
	}
	saved, err := store.read(ctx, store.root, leaf, maximumJournalBytes)
	if err != nil {
		return err
	}
	if !bytes.Equal(saved, sealed) {
		return phaseConflict()
	}
	if err := syncDirectory(store.root); err != nil {
		return err
	}
	if !store.liveMaintenance(plan) {
		return phaseConflict()
	}
	return ctx.Err()
}

// LoadMaintenanceAgent reads the operation's immutable Agent receipt after
// proving the repair worker has stopped. It remains valid after a reboot.
func (store *Store) LoadMaintenanceAgent(
	ctx context.Context,
	operationID string,
) (upgrade.MaintenanceAgent, bool, error) {
	plan, err := store.LoadMaintenancePlan(ctx, operationID)
	if err != nil {
		return upgrade.MaintenanceAgent{}, false, err
	}
	raw, err := store.read(ctx, store.root, maintenanceAgentLeaf(operationID), maximumJournalBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return upgrade.MaintenanceAgent{}, false, nil
	}
	if err != nil {
		return upgrade.MaintenanceAgent{}, false, err
	}
	receipt, err := jcs.Decode[maintenanceAgentReceipt](raw)
	if err != nil {
		return upgrade.MaintenanceAgent{}, false, err
	}
	if receipt.OperationID != operationID || receipt.RepairRelease != plan.RepairRelease ||
		receipt.Agent.AgentID != plan.ExpiredAssignment.Executor.AgentID {
		return upgrade.MaintenanceAgent{}, false, phaseConflict()
	}
	if err := receipt.Agent.Validate(); err != nil {
		return upgrade.MaintenanceAgent{}, false, err
	}
	return receipt.Agent, true, nil
}

func maintenanceAgentLeaf(operationID string) string {
	return "maintenance-agent-" + operationID + ".json"
}
