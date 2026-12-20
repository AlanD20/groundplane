package backup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	changestore "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsecrets"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type instanceRestoreSecretEvidenceReader interface {
	ResolveInstanceRestoreWorkEvidence(context.Context, *workqueue.Repository, *changestore.Repository,
		agentregistration.WorkAuthorization, *agentpb.WorkAttemptIdentity, uint32) (backupsecrets.InstanceRestoreWorkEvidence, error)
}

// InstanceRestoreSecretDelivery holds transient slots for the approved source.
// The channel sender consumes and clears Slots. Other callers must Clear.
type InstanceRestoreSecretDelivery struct {
	Plan     backingchange.Plan
	Effect   backingchange.Effect
	Artifact []byte
	Slots    map[agentpb.BackupSecretSlotPurpose][]byte
}

func (delivery *InstanceRestoreSecretDelivery) Clear() {
	if delivery != nil {
		clearBackupSecretSlotMap(delivery.Slots)
	}
}

// ResolveInstanceRestoreWorkSecretSlots is separate from ordinary Backup work
// admission. The native operation must already hold its exact candidate grant.
func (delivery *WorkSecretDelivery) ResolveInstanceRestoreWorkSecretSlots(ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	attempt *agentpb.WorkAttemptIdentity, ordinal uint32,
) (InstanceRestoreSecretDelivery, error) {
	if delivery == nil || delivery.resolver == nil || delivery.resolver.protector == nil ||
		delivery.queue == nil || delivery.backingChanges == nil {
		return InstanceRestoreSecretDelivery{}, errs.New(
			errs.KindInternal,
			"Backing Service restore credential delivery is unavailable",
		)
	}
	reader, ok := delivery.resolver.reader.(instanceRestoreSecretEvidenceReader)
	if !ok {
		return InstanceRestoreSecretDelivery{}, errs.New(
			errs.KindInternal,
			"Backing Service restore credential reader is unavailable",
		)
	}
	resolved, err := reader.ResolveInstanceRestoreWorkEvidence(
		ctx,
		delivery.queue,
		delivery.backingChanges,
		authorization,
		attempt,
		ordinal,
	)
	defer resolved.Evidence.Clear()
	if err != nil {
		return InstanceRestoreSecretDelivery{}, err
	}
	grant, err := backupwork.PrepareCredentialGrant(resolved.Attempt, ordinal, resolved.Conditions)
	if err != nil {
		return InstanceRestoreSecretDelivery{}, err
	}
	defer keyvalue.ClearMutationValues(grant.Mutations)
	committed, err := delivery.queue.Commit(ctx, grant)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return InstanceRestoreSecretDelivery{}, err
	}
	if !committed.Succeeded || !time.Now().Before(resolved.Attempt.Deadline) {
		return InstanceRestoreSecretDelivery{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore credential grant changed before delivery",
		)
	}
	// This slot set contains only Connector credentials and the current key.
	// Its operation authorization came exclusively from the native candidate.
	slots, err := delivery.resolver.openCapturedSlots(ctx, resolved.Attempt.TaskID, resolved.Attempt.Deadline,
		nil, resolved.Evidence, resolved.Purposes)
	if err != nil {
		return InstanceRestoreSecretDelivery{}, err
	}
	return InstanceRestoreSecretDelivery{Plan: resolved.Plan, Effect: resolved.Effect,
		Artifact: resolved.Artifact, Slots: slots}, nil
}
