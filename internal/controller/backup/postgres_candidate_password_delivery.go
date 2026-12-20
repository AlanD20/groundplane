package backup

import (
	"context"
	"crypto/sha256"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresCandidatePasswordResolver interface {
	ResolveStoredPostgresCandidatePassword(context.Context, attachments.Record, attachments.EncryptedFacts,
		postgrescandidateaccess.Credential, secretvalue.PlaintextConsumer) error
}

type PostgresCandidateCredentialDelivery struct {
	selector  *PostgresCandidateCredentialSelector
	passwords postgresCandidatePasswordResolver
}

func NewPostgresCandidateCredentialDelivery(selector *PostgresCandidateCredentialSelector,
	passwords postgresCandidatePasswordResolver,
) (*PostgresCandidateCredentialDelivery, error) {
	if selector == nil || passwords == nil {
		return nil, invalidPostgresCandidateCredential()
	}
	return &PostgresCandidateCredentialDelivery{selector: selector, passwords: passwords}, nil
}

func (delivery *PostgresCandidateCredentialDelivery) PostgresCandidateAccessReview(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresAccessReviewRequest,
) ([]byte, error) {
	if _, err := postgrescandidateaccess.ReviewRequestRoute(request); err != nil {
		return nil, err
	}
	review, err := delivery.selector.Review(ctx, auth, request.GetScope())
	if err != nil {
		return nil, err
	}
	return postgrescandidateaccess.EncodeReviewDelivery(request, postgrescandidateaccess.BoundReview{
		Scope: review.Scope, Review: review.Review,
	})
}

func (delivery *PostgresCandidateCredentialDelivery) PostgresCandidatePassword(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresPasswordRequest,
) ([]byte, error) {
	generation, review, binding, err := postgrescandidateaccess.PasswordRequestBinding(request)
	if err != nil {
		return nil, err
	}
	var ciphertext []byte
	_, err = delivery.selector.capture(
		ctx,
		auth,
		request.GetCandidate().GetScope(),
		func(ctx context.Context, capture postgresCandidateCredentialCapture, source []backingchange.PostgresCandidateCredential) error {
			scope := capture.review.Scope
			if scope.Review != review || !postgrescandidateaccess.MatchesReviewRequest(scope, request.GetCandidate()) {
				return invalidPostgresCandidateCredential()
			}
			slot, err := capture.slot(scope, generation)
			if err != nil {
				return err
			}
			ciphertext, err = delivery.sealPassword(
				ctx,
				slot,
				capture.review.Review.Credentials,
				source,
				request.GetRecipient(),
				binding,
			)
			return err
		},
	)
	if err != nil {
		clear(ciphertext)
		return nil, err
	}
	return ciphertext, nil
}

func (delivery *PostgresCandidateCredentialDelivery) sealPassword(
	ctx context.Context,
	slot PostgresCandidatePasswordSlot,
	review []postgrescandidateaccess.Credential,
	source []backingchange.PostgresCandidateCredential,
	recipient string,
	binding [sha256.Size]byte,
) ([]byte, error) {
	index := slices.IndexFunc(review, func(credential postgrescandidateaccess.Credential) bool {
		return credential.Generation == slot.Generation
	})
	if index < 0 || index >= len(source) {
		return nil, invalidPostgresCandidateCredential()
	}
	credential := source[index]
	if credential.Owner.Record.ID != slot.Generation.AttachID || credential.Owner.Revision != slot.OwnerRevision ||
		credential.Facts.Revision != slot.Generation.Revision || credential.Facts.ReadRevision != slot.ReadRevision ||
		credential.Facts.Record.CiphertextSHA256 != slot.Generation.CiphertextSHA256 {
		return nil, invalidPostgresCandidateCredential()
	}
	var ciphertext []byte
	calls := 0
	err := delivery.passwords.ResolveStoredPostgresCandidatePassword(
		ctx,
		credential.Owner.Record,
		credential.Facts.Record,
		review[index],
		func(password []byte) error {
			calls++
			if calls != 1 || !postgrescandidateaccess.ValidGeneratedPassword(password) {
				return invalidPostgresCandidateCredential()
			}
			plaintext := make([]byte, len(binding)+len(password))
			defer clear(plaintext)
			copy(plaintext, binding[:])
			copy(plaintext[len(binding):], password)
			var err error
			ciphertext, err = ageinfra.Encrypt(recipient, plaintext)
			return err
		},
	)
	if err != nil || calls != 1 || len(ciphertext) == 0 ||
		len(ciphertext) > postgrescandidateaccess.MaximumPasswordCiphertextBytes {
		clear(ciphertext)
		return nil, invalidPostgresCandidateCredential()
	}
	return ciphertext, nil
}
