package backup

import (
	"context"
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

func (delivery *WorkSecretDelivery) UseMySQLCandidateServingRoot(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeMySQLServingRootRequest,
	consume secretvalue.PlaintextConsumer,
) error {
	if delivery == nil || delivery.resolver == nil || delivery.resolver.protector == nil ||
		delivery.queue == nil || delivery.backingChanges == nil || ctx == nil || consume == nil {
		return errs.New(errs.KindInternal, "MySQL serving root delivery is unavailable")
	}
	if _, _, err := executionplan.MySQLServingRootRoute(request); err != nil {
		return err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return err
	}
	identity := authorization.Identity()
	claimed, err := workexecution.DecodeAgentAttempt(request.GetScope().GetScope().GetAttempt(), identity)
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
		return errs.New(errs.KindStateConflict, "MySQL serving root requires the current started Agent attempt")
	}
	scoped, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	ref := changestore.AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  identity,
	}
	evidence, err := delivery.backingChanges.PrepareMySQLServingRoot(
		scoped,
		ref,
		view.Work.ReadRevision,
		request,
		time.Now().UTC(),
	)
	defer evidence.Clear()
	if err != nil {
		return err
	}
	conditions, err := keyvalue.MergeExactGuards(evidence.Conditions, session)
	if err != nil {
		return err
	}
	if err := delivery.backingChanges.ConfirmGrantReplay(scoped, conditions); err != nil {
		return err
	}
	encrypted := &evidence.Encrypted
	ciphertext := encrypted.Ciphertext
	encrypted.Ciphertext = nil
	envelope, err := secretvalue.RestoreOwned(secretvalue.Metadata{
		Version: secretvalue.EnvelopeVersion(
			encrypted.EnvelopeVersion,
		), Cipher: secretvalue.CipherSuite(encrypted.Cipher),
		Digest: secretvalue.Digest{
			Algorithm: secretvalue.DigestAlgorithm(encrypted.DigestAlgorithm),
			Value:     encrypted.CiphertextSHA256,
		},
	}, ciphertext)
	if err != nil {
		return err
	}
	defer envelope.Clear()
	return delivery.resolver.protector.OpenOwned(scoped, &envelope, func(plaintext []byte) error {
		if !executionplan.ValidMySQLServingRootPassword(plaintext) {
			return errs.New(
				errs.KindStateConflict,
				"Reviewed MySQL serving root is not usable by the replacement engine",
			)
		}
		// Check session, generation and shutdown stage again after decrypting.
		if err := delivery.backingChanges.ConfirmGrantReplay(scoped, conditions); err != nil {
			return err
		}
		return consume(plaintext)
	})
}
