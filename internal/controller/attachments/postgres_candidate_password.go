package attachments

import (
	"context"
	"crypto/subtle"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/core"
	attachrecord "github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ResolveStoredPostgresCandidatePassword opens exactly the ready owner's
// password from fixed-revision candidate authority supplied by the caller.
func (service *FactService) ResolveStoredPostgresCandidatePassword(ctx context.Context, owner attachrecord.Record,
	facts attachrecord.EncryptedFacts, credential postgrescandidateaccess.Credential, use secretvalue.PlaintextConsumer,
) error {
	conflict := func() error {
		return errs.New(
			errs.KindStateConflict,
			"PostgreSQL candidate password differs from the selected credential owner",
		)
	}
	if ctx == nil || service == nil || use == nil || owner.Status != core.AttachReady || owner.HookBundle ||
		!owner.OwnsCredential() || owner.ID != facts.AttachID || owner.ID != credential.Generation.AttachID ||
		facts.CiphertextSHA256 != credential.Generation.CiphertextSHA256 {
		return conflict()
	}
	return service.openStoredBundle(ctx, owner, facts, func(bundle *attachFactBundle) error {
		identity := bundle.Identity
		if identity.Role != credential.Role || !postgrescandidateaccess.ValidGeneratedPassword(identity.Password) {
			return conflict()
		}
		var grantAttachID string
		if access := owner.PostgresReplacementAccess; access != nil &&
			access.Disposition == attachrecord.PostgresReplacementGrantOnly {
			grantAttachID = access.SelectedDatabaseID
			if credential.Database != "" || len(credential.GrantAttachIDs) != 1 ||
				credential.GrantAttachIDs[0] != grantAttachID ||
				len(identity.Grants) != 1 ||
				identity.Grants[0].AttachID != grantAttachID ||
				identity.Grants[0].Database != credential.GrantOnlyDatabase ||
				credential.GrantOnlyDatabase == "" {
				return conflict()
			}
		} else if identity.Database != credential.Database || credential.GrantOnlyDatabase != "" {
			return conflict()
		}
		for _, set := range bundle.Sets {
			if set.GrantAttachID != grantAttachID {
				continue
			}
			for _, fact := range set.Facts {
				if fact.Key == "pg_PASSWORD" && subtle.ConstantTimeCompare(fact.Value, identity.Password) == 1 {
					return use(identity.Password)
				}
			}
		}
		return conflict()
	})
}
