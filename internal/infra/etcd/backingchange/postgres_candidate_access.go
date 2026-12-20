package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresCandidateAccess contains opaque resource-owned facts selected by the
// approved current consumer closure. It authorizes neither a plaintext reveal
// nor database execution. A delivery owner must commit Conditions with the
// exact candidate execution lease before opening any selected password.
type PostgresCandidateAccess struct {
	Attempt       workexecution.Attempt
	Effect        change.Effect
	GrantRevision int64
	Consumers     []backupplanning.InstanceRestoreConsumer
	Credentials   []PostgresCandidateCredential
	Conditions    []keyvalue.Condition
	// LogicalOwnerRole binds the access projection to the owner selected by
	// a logical restore artifact. Physical restores use the full closure.
	LogicalOwnerRole string
}

// PostgresCandidateCredential preserves a current credential generation and
// its exact grant destinations. Shared consumers never add another password
// or extend the credential owner's reviewed grants.
type PostgresCandidateCredential struct {
	Owner  keyvalue.Versioned[attachments.Record]
	Facts  keyvalue.Versioned[attachments.EncryptedFacts]
	Grants []keyvalue.Versioned[attachments.Record]
}

func (access *PostgresCandidateAccess) Clear() {
	for index := range access.Credentials {
		facts := &access.Credentials[index].Facts.Record
		clear(facts.Ciphertext)
		facts.Ciphertext = nil
	}
	access.Credentials = nil
}

// PreparePostgresInstanceAccess opens only the private, first candidate grant.
// It returns today's reviewed access, independent of the historical archive's
// roles. A PostgreSQL candidate executor must also prove its private runtime
// identity and account for any historical access outside this closure.
func (repository *Repository) PreparePostgresInstanceAccess(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	at time.Time,
) (PostgresCandidateAccess, error) {
	if grantRevision <= 0 {
		return PostgresCandidateAccess{}, conflict(
			"PostgreSQL candidate access requires an acknowledged verification grant",
		)
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 1, at)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	if grant.ReplayRevision != grantRevision || grant.Effect.Step != change.VerifyCandidate ||
		len(grant.Change.Mutations) != 0 {
		return PostgresCandidateAccess{}, conflict("PostgreSQL candidate access grant is missing or superseded")
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(loaded.view.Attempt.Attempt,
		loaded.state.Plan, grant.Effect, grant.Inputs.Artifact)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	if artifact.GetArchive().
		GetFormat() !=
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return PostgresCandidateAccess{}, conflict("PostgreSQL candidate access requires a PostgreSQL recovery point")
	}
	access, err := repository.readPostgresCandidateAccess(ctx, loaded.state.Plan, grant.Inputs.Access, revision)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	access.Attempt, access.Effect, access.GrantRevision = loaded.view.Attempt.Attempt, grant.Effect, grantRevision
	guards := grant.Change.Conditions
	for _, condition := range access.Conditions {
		if !slices.Contains(guards, condition) {
			guards = append(guards, condition)
		}
	}
	access.Conditions = guards
	return access, nil
}

func (repository *Repository) readPostgresCandidateAccess(ctx context.Context, plan change.Plan,
	consumers []backupplanning.InstanceRestoreConsumer, revision int64,
) (PostgresCandidateAccess, error) {
	reference, err := InstanceConsumerReference(plan.Consumers.ID, consumers)
	if err != nil || reference != plan.Consumers || len(consumers) > backupruntime.MaxDatabaseRestoreConsumers {
		return PostgresCandidateAccess{}, conflict("candidate access differs from the reviewed consumer closure")
	}
	return repository.readReviewedPostgresCandidateAccess(ctx, plan, consumers, revision)
}

func (repository *Repository) readReviewedPostgresCandidateAccess(ctx context.Context, plan change.Plan,
	consumers []backupplanning.InstanceRestoreConsumer, revision int64,
) (_ PostgresCandidateAccess, resultErr error) {
	access := PostgresCandidateAccess{Consumers: consumers}
	defer func() {
		if resultErr != nil {
			access.Clear()
		}
	}()
	if len(consumers) == 0 {
		return access, nil
	}
	rows := make(map[string]backupplanning.InstanceRestoreConsumer, len(consumers))
	keys := make([]string, 0, len(consumers)*3)
	for _, consumer := range consumers {
		rows[consumer.AttachID] = consumer
		keys = append(keys, attachments.AttachKey(consumer.AttachID), attachments.AppliedBindingKey(consumer.AttachID))
		if consumer.AttachID == consumer.CredentialAttachID {
			keys = append(keys, attachments.AttachFactsKey(consumer.AttachID))
		}
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	defer keyvalue.ClearValues(values)
	selected := make(map[string]*keyvalue.KeyValue, len(values))
	records := make(map[string]keyvalue.Versioned[attachments.Record], len(consumers))
	for index, value := range values {
		if value == nil {
			return PostgresCandidateAccess{}, conflict("reviewed PostgreSQL candidate access is missing")
		}
		selected[keys[index]] = value
		access.Conditions = append(
			access.Conditions,
			keyvalue.Condition{Key: keys[index], ModRevision: value.ModRevision},
		)
	}
	for _, consumer := range consumers {
		value := selected[attachments.AttachKey(consumer.AttachID)]
		record, err := readReviewedCandidateAttach(plan, consumer, value)
		if err != nil {
			return PostgresCandidateAccess{}, err
		}
		records[consumer.AttachID] = keyvalue.Versioned[attachments.Record]{Record: record,
			Revision: value.ModRevision, ReadRevision: revision}
	}
	for _, consumer := range consumers {
		credential := records[consumer.CredentialAttachID]
		row := rows[consumer.CredentialAttachID]
		value := selected[attachments.AppliedBindingKey(consumer.AttachID)]
		if err := validateCandidateAppliedAccess(consumer, row, records[consumer.AttachID], credential, records, value); err != nil {
			return PostgresCandidateAccess{}, err
		}
		if consumer.AttachID == consumer.CredentialAttachID {
			facts, err := readCandidateCredentialFacts(
				consumer,
				selected[attachments.AttachFactsKey(consumer.AttachID)],
			)
			if err != nil {
				return PostgresCandidateAccess{}, err
			}
			grants := make([]keyvalue.Versioned[attachments.Record], 0, len(consumer.GrantAttachIDs))
			for _, id := range consumer.GrantAttachIDs {
				grants = append(grants, records[id])
			}
			access.Credentials = append(
				access.Credentials,
				PostgresCandidateCredential{Owner: credential, Grants: grants,
					Facts: keyvalue.Versioned[attachments.EncryptedFacts]{
						Record:       facts,
						Revision:     consumer.FactsRevision,
						ReadRevision: revision,
					}},
			)
		}
	}
	return access, nil
}

func validateCandidateAppliedAccess(
	consumer, ownerRow backupplanning.InstanceRestoreConsumer,
	consumerRecord, owner keyvalue.Versioned[attachments.Record],
	records map[string]keyvalue.Versioned[attachments.Record],
	value *keyvalue.KeyValue,
) error {
	if !owner.Record.OwnsCredential() || owner.Record.HookBundle || owner.Record.ID != consumer.CredentialAttachID ||
		owner.Revision != consumer.CredentialRevision || ownerRow.AttachSHA256 != consumer.CredentialSHA256 ||
		owner.Record.EnvironmentID != consumer.EnvironmentID || ownerRow.ProjectID != consumer.ProjectID ||
		ownerRow.TenantID != consumer.TenantID || owner.Record.BackingNetworkID != consumerRecord.Record.BackingNetworkID ||
		consumer.FactsRevision <= 0 || consumer.FactsRevision != ownerRow.FactsRevision ||
		consumer.FactsCiphertextSHA256 != ownerRow.FactsCiphertextSHA256 || !slices.Equal(owner.Record.GrantAttachIDs, consumer.GrantAttachIDs) {
		return conflict("reviewed PostgreSQL credential owner or grant closure changed")
	}
	if !matchesCandidateAccessRecord(value, consumer.AppliedBindingRevision, consumer.AppliedBindingSHA256) {
		return conflict("reviewed PostgreSQL applied access generation changed")
	}
	binding, err := attachments.DecodeAppliedBinding(value.Value)
	if err != nil {
		return err
	}
	defer binding.Clear()
	if binding.Facts == nil || binding.Facts.CiphertextSHA256 != consumer.FactsCiphertextSHA256 ||
		!matchesCandidateBinding(
			binding.Consumer,
			consumerRecord.Record,
		) || !matchesCandidateBinding(binding.Credential, owner.Record) {
		return conflict("reviewed PostgreSQL applied access differs from its current identity")
	}
	for _, grant := range binding.Grants {
		destination := records[grant.ID].Record
		if !destination.OwnsCredential() || !matchesCandidateBinding(grant, destination) {
			return conflict("reviewed PostgreSQL grant falls outside the current consumer closure")
		}
	}
	return nil
}

func readReviewedCandidateAttach(plan change.Plan, consumer backupplanning.InstanceRestoreConsumer,
	value *keyvalue.KeyValue,
) (attachments.Record, error) {
	if !matchesCandidateAccessRecord(value, consumer.AttachRevision, consumer.AttachSHA256) {
		return attachments.Record{}, conflict("reviewed PostgreSQL consumer attachment generation changed")
	}
	record, err := attachments.DecodeAttachRecord(value.Value)
	if err != nil {
		return attachments.Record{}, err
	}
	if record.Status != core.AttachReady || record.Operation != attachments.AttachOperationProvision ||
		record.ID != consumer.AttachID || record.EnvironmentID != consumer.EnvironmentID || record.ServiceID != consumer.ServiceID ||
		record.CredentialAttachID != consumer.CredentialAttachID || record.BackingProjectID != plan.BackingProject ||
		record.BackingEnvironmentID != plan.Environment || record.BackingServiceID != plan.Service {
		return attachments.Record{}, conflict("reviewed PostgreSQL consumer attachment belongs to another scope")
	}
	return record, nil
}

func readCandidateCredentialFacts(consumer backupplanning.InstanceRestoreConsumer,
	value *keyvalue.KeyValue,
) (attachments.EncryptedFacts, error) {
	if value == nil || consumer.FactsRevision <= 0 || value.ModRevision != consumer.FactsRevision {
		return attachments.EncryptedFacts{}, conflict("reviewed PostgreSQL credential envelope generation changed")
	}
	facts, err := attachments.DecodeAttachEncryptedFacts(value.Value)
	if err != nil {
		return attachments.EncryptedFacts{}, err
	}
	if facts.AttachID != consumer.AttachID || facts.CiphertextSHA256 != consumer.FactsCiphertextSHA256 {
		clear(facts.Ciphertext)
		return attachments.EncryptedFacts{}, conflict(
			"reviewed PostgreSQL credential envelope differs from the original generation",
		)
	}
	return facts, nil
}

func matchesCandidateAccessRecord(value *keyvalue.KeyValue, revision int64, expected string) bool {
	if value == nil || revision <= 0 || value.ModRevision != revision {
		return false
	}
	digest := sha256.Sum256(value.Value)
	return hex.EncodeToString(digest[:]) == expected
}

func matchesCandidateBinding(left, right attachments.Record) bool {
	bound, boundErr := attachments.BindingDigest(left)
	current, currentErr := attachments.BindingDigest(right)
	return boundErr == nil && currentErr == nil && bound == current
}
