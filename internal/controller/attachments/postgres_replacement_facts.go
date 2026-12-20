package attachments

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/core"
	attachrecord "github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// SealPostgresReplacementFacts reseals one exact retained owner for native
// publication. Keep the existing credential, including any previous password
// rotation, but export only the selected database's reviewed fact set. The
// native caller binds the predecessor revisions and writes the record and
// encrypted facts together with the replacement's serving generation.
func (service *FactService) SealPostgresReplacementFacts(ctx context.Context, prior attachrecord.Record,
	stored attachrecord.EncryptedFacts, projected attachrecord.Record,
) (attachrecord.EncryptedFacts, error) {
	var sealed attachrecord.EncryptedFacts
	access := projected.PostgresReplacementAccess
	if service == nil || service.protector == nil || ctx == nil || access == nil ||
		access.Disposition == attachrecord.PostgresReplacementExcluded || !prior.OwnsCredential() || !projected.OwnsCredential() ||
		prior.ID != projected.ID || stored.AttachID != prior.ID || attachrecord.ValidateAttachEncryptedFacts(stored) != nil {
		return sealed, invalidPostgresReplacementFacts()
	}
	expected, err := attachrecord.ProjectPostgresReplacementAccess(prior, *access)
	if err != nil {
		return sealed, err
	}
	approvedRecord, err := attachrecord.EncodeAttachRecord(expected)
	if err != nil {
		return sealed, err
	}
	projectedRecord, err := attachrecord.EncodeAttachRecord(projected)
	if err != nil {
		return sealed, err
	}
	if len(projected.FactSets) != 1 || !bytes.Equal(approvedRecord, projectedRecord) {
		return sealed, invalidPostgresReplacementFacts()
	}
	encoded, err := attachrecord.EncodeAttachEncryptedFacts(stored)
	if err != nil {
		return sealed, err
	}
	digest := sha256.Sum256(encoded)
	clearAttachBytes(encoded)
	if hex.EncodeToString(digest[:]) != access.PriorEncryptedFacts.SHA256 {
		return sealed, invalidPostgresReplacementFacts()
	}
	selected := projected.FactSets[0].GrantAttachID
	err = service.openStoredBundle(ctx, prior, stored, func(previous *attachFactBundle) error {
		identity := previous.Identity
		if (identity.Authentication != "" && identity.Authentication != core.BackingAuthenticationUsernamePassword) ||
			!postgresidentity.ValidGenerated(identity.Database) || !postgresidentity.ValidGenerated(identity.Role) ||
			!postgrescandidateaccess.ValidGeneratedPassword(identity.Password) {
			return invalidPostgresReplacementFacts()
		}
		index := slices.IndexFunc(
			previous.Sets,
			func(set attachFactValueSet) bool { return set.GrantAttachID == selected },
		)
		if index < 0 {
			return invalidPostgresReplacementFacts()
		}
		identity.Grants = nil
		if selected != "" {
			grant := slices.IndexFunc(
				previous.Identity.Grants,
				func(grant attachTaskGrantIdentity) bool { return grant.AttachID == selected },
			)
			if grant < 0 || !postgresidentity.ValidGenerated(previous.Identity.Grants[grant].Database) ||
				previous.Identity.Grants[grant].Database == identity.Database {
				return invalidPostgresReplacementFacts()
			}
			identity.Grants = previous.Identity.Grants[grant : grant+1]
		}
		filtered := attachFactBundle{Version: previous.Version, AttachID: previous.AttachID, Identity: identity,
			Sets: previous.Sets[index : index+1]}
		if !validAttachFactBundle(filtered, projected) {
			return invalidPostgresReplacementFacts()
		}
		var sealErr error
		sealed, sealErr = service.sealHookBundle(ctx, projected.ID, filtered)
		return sealErr
	})
	return sealed, err
}

func invalidPostgresReplacementFacts() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL replacement facts differ from the exact retained credential")
}
