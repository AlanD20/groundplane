package attachments

import (
	"context"
	"crypto/subtle"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/core"
	attachrecord "github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ResolveStoredMySQLCandidatePassword opens the fixed-revision MySQL owner
// envelope after the Controller has confirmed the isolated candidate's authority.
func (service *FactService) ResolveStoredMySQLCandidatePassword(
	ctx context.Context,
	owner attachrecord.Record,
	facts attachrecord.EncryptedFacts,
	credential *agentpb.BackingChangeMySQLPrivateAccessCredential,
	use secretvalue.PlaintextConsumer,
) error {
	conflict := func() error {
		return errs.New(errs.KindStateConflict, "MySQL candidate password differs from the reviewed credential owner")
	}
	if ctx == nil || service == nil || use == nil || owner.Status != core.AttachReady || owner.HookBundle ||
		!owner.OwnsCredential() || owner.ID != facts.AttachID || owner.ID != credential.GetAttachId() ||
		facts.CiphertextSHA256 != hex.EncodeToString(credential.GetCiphertextSha256()) {
		return conflict()
	}
	return service.openStoredBundle(ctx, owner, facts, func(bundle *attachFactBundle) error {
		if bundle.Identity.Role != credential.GetAccount() || bundle.Identity.Database != credential.GetDatabase() ||
			!postgrescandidateaccess.ValidGeneratedPassword(bundle.Identity.Password) {
			return conflict()
		}
		for _, set := range bundle.Sets {
			if set.GrantAttachID != "" {
				continue
			}
			for _, fact := range set.Facts {
				if fact.Key == "mysql_PASSWORD" &&
					subtle.ConstantTimeCompare(fact.Value, bundle.Identity.Password) == 1 {
					return use(bundle.Identity.Password)
				}
			}
		}
		return conflict()
	})
}
