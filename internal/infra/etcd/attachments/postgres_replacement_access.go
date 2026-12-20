package attachments

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplacementDisposition string

const (
	PostgresReplacementSelectedDatabase PostgresReplacementDisposition = "selected_database"
	PostgresReplacementGrantOnly        PostgresReplacementDisposition = "grant_only"
	PostgresReplacementExcluded         PostgresReplacementDisposition = "excluded"
)

type PostgresReplacementAncestor struct {
	Revision int64  `json:"revision"`
	SHA256   string `json:"sha256"`
}

// PostgresReplacementAccess records the applied connection scope after a
// single-database replacement. CredentialAttachID still names the authored
// role owner. The prior rows are retained by the replacement publication.
type PostgresReplacementAccess struct {
	TaskID              string                         `json:"task_id"`
	WorkItemID          string                         `json:"work_item_id"`
	Plan                workexecution.Input            `json:"plan"`
	CandidateVolumeID   string                         `json:"candidate_volume_id"`
	SelectedDatabaseID  string                         `json:"selected_database_attach_id"`
	Disposition         PostgresReplacementDisposition `json:"disposition"`
	PriorAttach         PostgresReplacementAncestor    `json:"prior_attach"`
	PriorAppliedBinding PostgresReplacementAncestor    `json:"prior_applied_binding"`
	PriorEncryptedFacts PostgresReplacementAncestor    `json:"prior_encrypted_facts"`
}

// ProjectPostgresReplacementAccess keeps only already-declared fact schemas
// authorized by the reviewed replacement. The publication owner must check
// the revisions, protect the predecessor rows and reseal retained facts.
func ProjectPostgresReplacementAccess(prior Record, access PostgresReplacementAccess) (Record, error) {
	if prior.Status != core.AttachReady || prior.Operation != AttachOperationProvision || prior.HookBundle {
		return Record{}, invalidPostgresReplacementAccess()
	}
	encoded, err := EncodeAttachRecord(prior)
	if err != nil {
		return Record{}, err
	}
	defer clear(encoded)
	digest := sha256.Sum256(encoded)
	if hex.EncodeToString(digest[:]) != access.PriorAttach.SHA256 {
		return Record{}, invalidPostgresReplacementAccess()
	}
	var selectedFactSet string
	switch access.Disposition {
	case PostgresReplacementSelectedDatabase:
		if prior.CredentialAttachID != access.SelectedDatabaseID {
			return Record{}, invalidPostgresReplacementAccess()
		}
	case PostgresReplacementGrantOnly, PostgresReplacementExcluded:
		if prior.CredentialAttachID == access.SelectedDatabaseID {
			return Record{}, invalidPostgresReplacementAccess()
		}
		selectedFactSet = access.SelectedDatabaseID
	default:
		return Record{}, invalidPostgresReplacementAccess()
	}
	position := slices.IndexFunc(
		prior.FactSets,
		func(set FactSetMetadata) bool { return set.GrantAttachID == selectedFactSet },
	)
	if (position < 0) != (access.Disposition == PostgresReplacementExcluded) {
		return Record{}, invalidPostgresReplacementAccess()
	}
	projected := prior
	projected.PostgresReplacementAccess = &access
	projected.GrantAttachIDs, projected.FactSets = nil, nil
	if position >= 0 {
		projected.FactSets = CloneAttachFactSets(prior.FactSets[position : position+1])
		if selectedFactSet != "" && projected.OwnsCredential() {
			projected.GrantAttachIDs = []string{selectedFactSet}
		}
	} else {
		projected.Operation, projected.Status, projected.TaskID = AttachOperationDetach, core.AttachDetached, access.TaskID
	}
	if err := ValidateAttachRecord(projected); err != nil {
		return Record{}, err
	}
	return projected, nil
}

func validatePostgresReplacementAccess(record Record) error {
	access := record.PostgresReplacementAccess
	if record.HookBundle || ids.Validate(ids.KindTask, access.TaskID) != nil ||
		ids.Validate(ids.KindWorkItem, access.WorkItemID) != nil ||
		ids.Validate(ids.KindPlan, access.Plan.ID) != nil ||
		access.Plan.Validate() != nil ||
		ids.Validate(ids.KindVolume, access.CandidateVolumeID) != nil ||
		ids.Validate(ids.KindAttach, access.SelectedDatabaseID) != nil ||
		!validPostgresReplacementAncestor(access.PriorAttach) ||
		!validPostgresReplacementAncestor(access.PriorAppliedBinding) ||
		!validPostgresReplacementAncestor(access.PriorEncryptedFacts) {
		return invalidPostgresReplacementAccess()
	}
	if access.Disposition == PostgresReplacementExcluded {
		if record.Status != core.AttachDetached || record.Operation != AttachOperationDetach ||
			record.TaskID != access.TaskID ||
			record.CredentialAttachID == access.SelectedDatabaseID ||
			len(record.FactSets) != 0 ||
			len(record.GrantAttachIDs) != 0 {
			return invalidPostgresReplacementAccess()
		}
		return nil
	}
	if record.Status != core.AttachReady || record.Operation != AttachOperationProvision {
		return invalidPostgresReplacementAccess()
	}
	switch access.Disposition {
	case PostgresReplacementSelectedDatabase:
		if record.CredentialAttachID != access.SelectedDatabaseID || len(record.GrantAttachIDs) != 0 {
			return invalidPostgresReplacementAccess()
		}
		return validateAttachFactSetMetadata(record.FactSets, []string{""})
	case PostgresReplacementGrantOnly:
		var grants []string
		if record.OwnsCredential() {
			grants = []string{access.SelectedDatabaseID}
		}
		if record.CredentialAttachID == access.SelectedDatabaseID || !slices.Equal(record.GrantAttachIDs, grants) {
			return invalidPostgresReplacementAccess()
		}
		return validateAttachFactSetMetadata(record.FactSets, []string{access.SelectedDatabaseID})
	default:
		return invalidPostgresReplacementAccess()
	}
}

func validPostgresReplacementAncestor(ancestor PostgresReplacementAncestor) bool {
	return ancestor.Revision > 0 && recordcodec.ValidSHA256(ancestor.SHA256)
}

func validateAppliedPostgresReplacementAccess(binding AppliedBinding) error {
	consumer := binding.Consumer.PostgresReplacementAccess
	credential := binding.Credential.PostgresReplacementAccess
	if consumer == nil && credential == nil {
		for _, grant := range binding.Grants {
			if access := grant.PostgresReplacementAccess; access != nil &&
				access.Disposition != PostgresReplacementSelectedDatabase {
				return invalidPostgresReplacementAccess()
			}
		}
		return nil
	}
	if !samePostgresReplacementGeneration(consumer, credential) || consumer.Disposition != credential.Disposition ||
		!AttachFactSetsEqual(binding.Consumer.FactSets, binding.Credential.FactSets) ||
		binding.Consumer.ID == binding.Credential.ID && !samePostgresReplacementAccess(consumer, credential) ||
		consumer.PriorEncryptedFacts != credential.PriorEncryptedFacts {
		return invalidPostgresReplacementAccess()
	}
	for _, grant := range binding.Grants {
		access := grant.PostgresReplacementAccess
		if !samePostgresReplacementGeneration(credential, access) ||
			access.Disposition != PostgresReplacementSelectedDatabase {
			return invalidPostgresReplacementAccess()
		}
	}
	return nil
}

func samePostgresReplacementGeneration(left, right *PostgresReplacementAccess) bool {
	return left != nil && right != nil && left.TaskID == right.TaskID && left.WorkItemID == right.WorkItemID &&
		left.Plan == right.Plan && left.CandidateVolumeID == right.CandidateVolumeID && left.SelectedDatabaseID == right.SelectedDatabaseID
}

func samePostgresReplacementAccess(left, right *PostgresReplacementAccess) bool {
	return left == nil && right == nil || left != nil && right != nil && *left == *right
}

func invalidPostgresReplacementAccess() error {
	return errs.New(
		errs.KindStateConflict,
		"applied PostgreSQL Attach access differs from the reviewed database replacement",
	)
}
