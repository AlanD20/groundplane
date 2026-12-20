package attachments

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/attachplan"
	attachinputs "github.com/AlanD20/groundplane/internal/infra/etcd/blueprintattachinputs"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ResolveCapturedProvisionIdentity opens the identity sealed at admission.
// Plan reconstruction cannot select new credentials from current backing state.
func (service *FactService) ResolveCapturedProvisionIdentity(
	ctx context.Context, generation attachinputs.Generation, consume attachplan.IdentityConsumer,
) error {
	if service == nil || ctx == nil || consume == nil || attachinputs.Validate(generation) != nil ||
		generation.Provision == nil || generation.CredentialOwnerID != generation.AttachID {
		return errs.New(errs.KindValidationFailed, "Captured Attach provisioning identity is invalid")
	}
	if generation.Provision.Candidate.PostgresReplacementAccess != nil ||
		generation.Provision.Credential.Record.PostgresReplacementAccess != nil {
		return errs.New(
			errs.KindStateConflict,
			"PostgreSQL replacement access cannot authorize ordinary database provisioning",
		)
	}
	return service.openStoredBundle(ctx, generation.Provision.Credential.Record, generation.GeneratedInputs,
		func(bundle *attachFactBundle) error { return consumeAttachTaskIdentity(bundle, consume) })
}
