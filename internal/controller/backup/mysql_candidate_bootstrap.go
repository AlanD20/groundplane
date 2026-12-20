package backup

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	changestore "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlBootstrapEnvelopeDomain = "groundplane/mysql-candidate-bootstrap/v1\x00"

// UseMySQLCandidateBootstrap lends the isolated candidate password for the
// duration of consume only, after confirming the exact native scope and the
// authenticated Agent session. The consumer must not retain the owned buffer.
func (delivery *WorkSecretDelivery) UseMySQLCandidateBootstrap(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeMySQLBootstrapRequest,
	consume secretvalue.PlaintextConsumer,
) error {
	if delivery == nil || delivery.resolver == nil || delivery.resolver.protector == nil ||
		delivery.queue == nil || delivery.backingChanges == nil || ctx == nil || consume == nil {
		return errs.New(errs.KindInternal, "MySQL candidate bootstrap delivery is unavailable")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return err
	}
	identity := authorization.Identity()
	runtime, _, err := executionplan.MySQLBootstrapRoute(request)
	if err != nil {
		return err
	}
	scope := request.GetScope()
	claimed, err := workexecution.DecodeAgentAttempt(scope.GetAttempt(), identity)
	if err != nil {
		return err
	}
	view, err := delivery.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, identity)
	if err != nil {
		return err
	}
	attempt := view.Attempt.Attempt
	if !view.CurrentExecutor || !view.ActiveAttempt || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Work.Item.Item.Phase != workexecution.Running ||
		!workexecution.SameAssignment(claimed, attempt) {
		return errs.New(errs.KindStateConflict, "MySQL candidate bootstrap requires the current started Agent attempt")
	}
	scoped, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	ref := changestore.AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  identity,
	}
	protector := delivery.resolver.protector
	prepared, err := delivery.backingChanges.PrepareMySQLBootstrap(
		scoped,
		ref,
		view.Work.ReadRevision,
		scope,
		runtime,
		time.Now().UTC(),
		func(ctx context.Context, binding changestore.MySQLBootstrapBinding) (changestore.MySQLBootstrapCredential, error) {
			return sealMySQLCandidateBootstrap(ctx, protector, binding)
		},
	)
	defer prepared.Credential.Clear()
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if err != nil {
		return err
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
	if err != nil {
		return err
	}
	if prepared.ReplayRevision > 0 {
		if err := delivery.backingChanges.ConfirmGrantReplay(scoped, prepared.Change.Conditions); err != nil {
			return err
		}
	} else {
		committed, err := delivery.queue.Commit(scoped, prepared.Change)
		keyvalue.ClearValues(committed.FailureReads)
		if err != nil {
			return err
		}
		if !committed.Succeeded || committed.Revision <= scope.GetGrantRevision() {
			return errs.New(errs.KindStateConflict, "MySQL candidate bootstrap authority changed before delivery")
		}
	}
	return openMySQLCandidateBootstrap(scoped, protector, prepared.Credential, prepared.Credential.Binding, consume)
}

func sealMySQLCandidateBootstrap(ctx context.Context, protector *secretvalue.Protector,
	binding changestore.MySQLBootstrapBinding,
) (changestore.MySQLBootstrapCredential, error) {
	var zero changestore.MySQLBootstrapCredential
	digest, err := binding.Digest()
	if err != nil {
		return zero, err
	}
	var entropy [executionplan.MySQLBootstrapEntropyBytes]byte
	defer clear(entropy[:])
	if _, err := rand.Read(entropy[:]); err != nil {
		return zero, errs.New(errs.KindInternal, "MySQL candidate bootstrap randomness is unavailable")
	}
	encoding := base64.RawURLEncoding
	scopeSize := len(mysqlBootstrapEnvelopeDomain) + sha256.Size
	plaintext := make([]byte, scopeSize+encoding.EncodedLen(len(entropy)))
	defer clear(plaintext)
	copy(plaintext, mysqlBootstrapEnvelopeDomain)
	copy(plaintext[len(mysqlBootstrapEnvelopeDomain):], digest[:])
	encoding.Encode(plaintext[scopeSize:], entropy[:])
	envelope, err := protector.Seal(ctx, plaintext)
	if err != nil {
		return zero, err
	}
	defer envelope.Clear()
	return changestore.MySQLBootstrapCredential{Binding: binding, CiphertextSHA256: envelope.Metadata().Digest.Value,
		Ciphertext: envelope.Ciphertext()}, nil
}

func openMySQLCandidateBootstrap(
	ctx context.Context,
	protector *secretvalue.Protector,
	credential changestore.MySQLBootstrapCredential,
	binding changestore.MySQLBootstrapBinding,
	consume secretvalue.PlaintextConsumer,
) error {
	digest, err := binding.Digest()
	if err != nil {
		return err
	}
	metadata := secretvalue.Metadata{Version: secretvalue.EnvelopeVersion1, Cipher: secretvalue.CipherSuiteAgeX25519,
		Digest: secretvalue.Digest{Algorithm: secretvalue.DigestAlgorithmSHA256, Value: credential.CiphertextSHA256}}
	envelope, err := secretvalue.Restore(metadata, credential.Ciphertext)
	if err != nil {
		return err
	}
	defer envelope.Clear()
	scopeSize := len(mysqlBootstrapEnvelopeDomain) + sha256.Size
	encoding := base64.RawURLEncoding
	err = protector.OpenOwned(ctx, &envelope, func(plaintext []byte) error {
		if len(plaintext) != scopeSize+encoding.EncodedLen(executionplan.MySQLBootstrapEntropyBytes) ||
			subtle.ConstantTimeCompare(
				plaintext[:len(mysqlBootstrapEnvelopeDomain)],
				[]byte(mysqlBootstrapEnvelopeDomain),
			) != 1 ||
			subtle.ConstantTimeCompare(plaintext[len(mysqlBootstrapEnvelopeDomain):scopeSize], digest[:]) != 1 {
			return errs.New(errs.KindStateConflict, "MySQL candidate bootstrap ciphertext belongs to another authority")
		}
		password := plaintext[scopeSize:]
		if !executionplan.ValidMySQLBootstrapPassword(password) {
			return errs.New(
				errs.KindStateConflict,
				"MySQL candidate bootstrap ciphertext has an invalid password format",
			)
		}
		return consume(password)
	})
	if err != nil {
		return err
	}
	return ctx.Err()
}
