package backingchange

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplacementAccessKind = "postgres-replacement-access"

// SealPostgresReplacementFacts preserves the captured credential and limits its
// authenticated facts to the exact approved projection.
type SealPostgresReplacementFacts func(context.Context, attachments.Record, attachments.EncryptedFacts, attachments.Record) (attachments.EncryptedFacts, error)

// SetPostgresReplacementFactSealer is called during Controller construction.
func (repository *Repository) SetPostgresReplacementFactSealer(seal SealPostgresReplacementFacts) {
	repository.sealPostgresReplacementFacts = seal
}

type postgresReplacementAccessHistory struct {
	TaskID       string                   `json:"task_id"`
	WorkID       string                   `json:"work_id"`
	Plan         workexecution.Input      `json:"plan"`
	Consumers    workexecution.Input      `json:"consumers"`
	Environments []string                 `json:"environments"`
	Rows         []postgresReplacementRow `json:"rows"`
}

type postgresReplacementRow struct {
	Key           string `json:"key"`
	PriorRevision int64  `json:"prior_revision"`
	Prior         []byte `json:"prior,omitempty"`
	CurrentSHA256 string `json:"current_sha256,omitempty"`
	Unchanged     bool   `json:"unchanged,omitempty"`
}

func postgresReplacementAccessKey(workID string) string {
	return StateKey(workID) + "/postgres-replacement-access"
}

// Check the rollback payload and current ownership before allowing any
// predecessor shutdown. The final transaction still measures the verified
// serving and Blueprint fragments that do not exist at this boundary.
func (repository *Repository) checkPostgresReplacementFenceBudget(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, inputs InstanceInputs,
) error {
	projected, _, err := repository.preparePostgresReplacementAccess(ctx, ref, revision, loaded, inputs)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(projected.Mutations)
	owned, err := repository.prepareOwnedLockReleaseWithin(ctx, loaded, loaded.state.OwnerConditions,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(owned.Mutations)
	joined, err := workqueue.JoinChanges(projected, owned)
	if err != nil {
		return err
	}
	budget, err := repository.work.Measure(ctx, joined)
	if err != nil {
		return err
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, joined.Conditions))
	if max(compares, len(joined.Mutations)) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm ||
		budget.Bytes > keyvalue.MaximumBytes {
		return conflict("logical PostgreSQL access and rollback ancestry exceed the atomic settlement budget")
	}
	return nil
}

type postgresReplacementProjection struct {
	consumer backupplanning.InstanceRestoreConsumer
	prior    attachments.Record
	current  attachments.Record
}

func (repository *Repository) preparePostgresReplacementAccess(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	inputs InstanceInputs,
) (_ workqueue.Change, _ string, resultErr error) {
	seal := repository.sealPostgresReplacementFacts
	if seal == nil || len(inputs.Access) == 0 || len(inputs.Access) > backupruntime.MaxDatabaseRestoreConsumers {
		return workqueue.Change{}, "", conflict(
			"logical PostgreSQL publication lacks credential or reviewed consumer authority",
		)
	}
	plan := loaded.state.Plan
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil {
		return workqueue.Change{}, "", err
	}
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact); err != nil {
		return workqueue.Change{}, "", err
	}
	logical := artifact.GetPostgresLogicalReplacement()
	if logical == nil {
		return workqueue.Change{}, "", conflict("logical PostgreSQL publication lacks a selected database")
	}

	projections := make(map[string]postgresReplacementProjection, len(inputs.Access))
	versioned := make(map[string]keyvalue.Versioned[attachments.Record], len(inputs.Access))
	keys := make([]string, 0, len(inputs.Access)*3)
	for _, consumer := range inputs.Access {
		keys = append(keys, attachments.AttachKey(consumer.AttachID), attachments.AppliedBindingKey(consumer.AttachID))
		if consumer.AttachID == consumer.CredentialAttachID {
			keys = append(keys, attachments.AttachFactsKey(consumer.AttachID))
		}
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return workqueue.Change{}, "", err
	}
	defer keyvalue.ClearValues(values)
	rows := make(map[string]*keyvalue.KeyValue, len(values))
	for index, value := range values {
		if value == nil || value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > revision {
			return workqueue.Change{}, "", conflict("logical PostgreSQL publication lost a reviewed Attach row")
		}
		rows[value.Key] = value
	}
	history := postgresReplacementAccessHistory{TaskID: ref.TaskID, WorkID: ref.WorkID, Plan: loaded.state.Cutover.Plan,
		Consumers: plan.Consumers, Environments: []string{plan.Environment}}
	defer history.clear()
	retained := logical.GetRetainedConsumerAttachIds()
	selected := logical.GetSourceAttachId()
	retainedCount := 0
	for _, consumer := range inputs.Access {
		value := rows[attachments.AttachKey(consumer.AttachID)]
		prior, err := readReviewedCandidateAttach(plan, consumer, value)
		if err != nil {
			return workqueue.Change{}, "", err
		}
		disposition := attachments.PostgresReplacementExcluded
		if slices.Contains(retained, prior.ID) {
			disposition = attachments.PostgresReplacementGrantOnly
			if prior.CredentialAttachID == selected {
				disposition = attachments.PostgresReplacementSelectedDatabase
			}
			retainedCount++
		}
		priorFacts := rows[attachments.AttachFactsKey(prior.CredentialAttachID)]
		if priorFacts == nil {
			return workqueue.Change{}, "", conflict("logical PostgreSQL publication lost the reviewed credential owner")
		}
		current, err := attachments.ProjectPostgresReplacementAccess(prior, attachments.PostgresReplacementAccess{
			TaskID: ref.TaskID, WorkItemID: ref.WorkID, Plan: loaded.state.Cutover.Plan, CandidateVolumeID: plan.CandidateVolume,
			SelectedDatabaseID: selected, Disposition: disposition, PriorAttach: replacementAncestor(value),
			PriorAppliedBinding: replacementAncestor(rows[attachments.AppliedBindingKey(prior.ID)]),
			PriorEncryptedFacts: replacementAncestor(priorFacts),
		})
		if err != nil {
			return workqueue.Change{}, "", err
		}
		projections[prior.ID] = postgresReplacementProjection{consumer: consumer, prior: prior, current: current}
		versioned[prior.ID] = keyvalue.Versioned[attachments.Record]{
			Record:       prior,
			Revision:     value.ModRevision,
			ReadRevision: revision,
		}
		history.Environments = append(history.Environments, prior.EnvironmentID)
	}
	slices.Sort(history.Environments)
	history.Environments = slices.Compact(history.Environments)
	if retainedCount != len(retained) || !projections[selected].current.OwnsCredential() {
		return workqueue.Change{}, "", conflict(
			"logical PostgreSQL publication differs from the reviewed retained consumer set",
		)
	}

	var publication workqueue.Change
	defer func() {
		if resultErr != nil {
			keyvalue.ClearMutationValues(publication.Mutations)
		}
	}()
	resealed := make(map[string]attachments.EncryptedFacts, retainedCount)
	defer func() {
		for _, facts := range resealed {
			clear(facts.Ciphertext)
		}
	}()
	for _, consumer := range inputs.Access {
		projection := projections[consumer.AttachID]
		if !projection.prior.OwnsCredential() {
			continue
		}
		row := rows[attachments.AttachFactsKey(consumer.AttachID)]
		previous, err := readCandidateCredentialFacts(consumer, row)
		if err != nil {
			return workqueue.Change{}, "", err
		}
		var current []byte
		if !projection.excluded() {
			facts, sealErr := seal(ctx, projection.prior, previous, projection.current)
			clear(previous.Ciphertext)
			if sealErr != nil {
				return workqueue.Change{}, "", sealErr
			}
			resealed[consumer.AttachID] = facts
			current, err = attachments.EncodeAttachEncryptedFacts(facts)
			if err != nil {
				return workqueue.Change{}, "", err
			}
		} else {
			clear(previous.Ciphertext)
		}
		history.add(&publication, row, current, false)
	}

	for _, consumer := range inputs.Access {
		projection := projections[consumer.AttachID]
		owner := projections[consumer.CredentialAttachID]
		bindingRow := rows[attachments.AppliedBindingKey(consumer.AttachID)]
		if err := validateCandidateAppliedAccess(consumer, owner.consumer, versioned[consumer.AttachID],
			versioned[consumer.CredentialAttachID], versioned, bindingRow); err != nil {
			return workqueue.Change{}, "", err
		}
		var binding []byte
		if !projection.excluded() {
			facts, exists := resealed[owner.prior.ID]
			if !exists {
				return workqueue.Change{}, "", conflict(
					"logical PostgreSQL publication lost the retained credential envelope",
				)
			}
			binding, err = encodePostgresReplacementBinding(
				bindingRow,
				projection.current,
				owner.current,
				projections[selected].current,
				facts,
			)
			if err != nil {
				return workqueue.Change{}, "", err
			}
		}
		history.add(&publication, bindingRow, binding, false)
		record, err := attachments.EncodeAttachRecord(projection.current)
		if err != nil {
			return workqueue.Change{}, "", err
		}
		history.add(&publication, rows[attachments.AttachKey(consumer.AttachID)], record, false)
	}
	if err := repository.addPostgresReplacementIndexes(ctx, revision, inputs.Access, projections, &history, &publication); err != nil {
		return workqueue.Change{}, "", err
	}
	historyKey := postgresReplacementAccessKey(ref.WorkID)
	raw, err := recordcodec.Encode(postgresReplacementAccessKind, history)
	if err != nil {
		return workqueue.Change{}, "", err
	}
	if len(raw) > keyvalue.MaximumBytes {
		clear(raw)
		return workqueue.Change{}, "", conflict(
			"logical PostgreSQL rollback ancestry exceeds the native transaction byte limit",
		)
	}
	publication.Conditions = append(publication.Conditions, keyvalue.Condition{Key: historyKey})
	publication.Mutations = append(
		publication.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: historyKey, Value: raw},
	)
	return publication, evidence(raw, history.Plan).SHA256, nil
}

func (projection postgresReplacementProjection) excluded() bool {
	return projection.current.PostgresReplacementAccess.Disposition == attachments.PostgresReplacementExcluded
}

func replacementAncestor(row *keyvalue.KeyValue) attachments.PostgresReplacementAncestor {
	return attachments.PostgresReplacementAncestor{
		Revision: row.ModRevision,
		SHA256:   evidence(row.Value, workexecution.Input{}).SHA256,
	}
}

func (history *postgresReplacementAccessHistory) add(
	publication *workqueue.Change,
	prior *keyvalue.KeyValue,
	current []byte,
	unchanged bool,
) {
	row := postgresReplacementRow{Key: prior.Key, PriorRevision: prior.ModRevision, Unchanged: unchanged}
	publication.Conditions = append(
		publication.Conditions,
		keyvalue.Condition{Key: row.Key, ModRevision: row.PriorRevision},
	)
	if unchanged {
		row.CurrentSHA256 = evidence(prior.Value, history.Plan).SHA256
	} else {
		row.Prior = slices.Clone(prior.Value)
		mutation := keyvalue.Mutation{Key: row.Key, Type: keyvalue.MutationDelete}
		if current != nil {
			row.CurrentSHA256 = evidence(current, history.Plan).SHA256
			mutation.Type, mutation.Value = keyvalue.MutationPut, current
		}
		publication.Mutations = append(publication.Mutations, mutation)
	}
	history.Rows = append(history.Rows, row)
}

func (history *postgresReplacementAccessHistory) clear() {
	for _, row := range history.Rows {
		clear(row.Prior)
	}
}

func encodePostgresReplacementBinding(row *keyvalue.KeyValue, consumer, owner, selected attachments.Record,
	facts attachments.EncryptedFacts,
) ([]byte, error) {
	binding, err := attachments.DecodeAppliedBinding(row.Value)
	if err != nil {
		return nil, err
	}
	binding.Clear()
	binding.Consumer, binding.Credential, binding.Facts = consumer, owner, &facts
	binding.Grants = nil
	if len(owner.GrantAttachIDs) != 0 {
		binding.Grants = []attachments.Record{selected}
	}
	return attachments.EncodeAppliedBinding(binding)
}
