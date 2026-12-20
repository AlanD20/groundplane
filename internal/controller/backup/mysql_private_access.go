package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type mysqlPrivateAccessFacts interface {
	postgresCandidateIdentityResolver
	ResolveStoredMySQLCandidatePassword(context.Context, attachments.Record, attachments.EncryptedFacts,
		*agentpb.BackingChangeMySQLPrivateAccessCredential, secretvalue.PlaintextConsumer) error
}

type MySQLPrivateAccessDelivery struct {
	queue   *workqueue.Repository
	changes *backingchange.Repository
	facts   mysqlPrivateAccessFacts
}

func NewMySQLPrivateAccessDelivery(queue *workqueue.Repository, changes *backingchange.Repository,
	facts mysqlPrivateAccessFacts,
) (*MySQLPrivateAccessDelivery, error) {
	if queue == nil || changes == nil || facts == nil {
		return nil, invalidMySQLPrivateAccess()
	}
	return &MySQLPrivateAccessDelivery{queue: queue, changes: changes, facts: facts}, nil
}

func (delivery *MySQLPrivateAccessDelivery) MySQLPrivateAccess(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	process [16]byte,
	wire *agentpb.BackingChangeMySQLPrivateAccessRequest,
) (_ *agentpb.BackingChangeMySQLPrivateAccessAck, resultErr error) {
	if _, err := executionplan.MySQLPrivateAccessRoute(wire); err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope := wire.GetScope()
	claimed, err := workexecution.DecodeAgentAttempt(scope.GetAttempt(), authorization.Identity())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, claimed.Deadline)
	defer cancel()
	view, err := delivery.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Attempt.Attempt.StartedAt == nil || process == ([16]byte{}) {
		return nil, invalidMySQLPrivateAccess()
	}
	request := backingchange.MySQLInstanceAccessRequest{Scope: scope, ProcessGeneration: process,
		LaunchRevision: wire.GetLaunchRevision(), LoaderRevision: wire.GetLoaderRevision()}
	if observed := wire.GetObserved(); observed != nil {
		request.Observation = backingchange.MySQLInstanceAccessObservation{
			ContainerID: observed.GetContainerId(), PrivateNetworkID: observed.GetPrivateNetworkId(), DataVolume: observed.GetDataVolume(),
			LocalImageID: observed.GetLocalImageId(), ServerUUID: observed.GetServerUuid(), ServerVersion: observed.GetServerVersion(),
			LoaderID: observed.GetLoaderId(), CatalogSHA256: hex.EncodeToString(observed.GetCatalogSha256()),
			StartedAt: time.Unix(0, observed.GetStartedAtUnixNano()).
				UTC(),
			ObservedAt: time.Unix(0, observed.GetObservedAtUnixNano()).UTC(),
			DataDevice: observed.GetDataDevice(), DataInode: observed.GetDataInode(),
		}
	}
	ref := backingchange.AttemptRef{
		TaskID:    claimed.TaskID,
		WorkID:    claimed.WorkItemID,
		AttemptID: claimed.ID,
		Executor:  claimed.Executor,
	}
	revision, at := view.Work.ReadRevision, time.Now().UTC()
	ack := &agentpb.BackingChangeMySQLPrivateAccessAck{Accepted: proto.CloneOf(wire)}
	defer func() {
		if resultErr != nil {
			executionplan.ClearMySQLPrivateAccessAck(ack)
		}
	}()
	if wire.GetLookup() {
		ack.ProofRevision, err = delivery.commitProof(ctx, ref, revision, request, nil, guards, at)
	} else {
		err = delivery.applyReview(ctx, ref, revision, request, wire, ack, guards, at)
	}
	if err != nil {
		return nil, err
	}
	if err := executionplan.OpenMySQLPrivateAccessAck(ack, wire); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ack, nil
}

func (delivery *MySQLPrivateAccessDelivery) applyReview(
	ctx context.Context,
	ref backingchange.AttemptRef,
	revision int64,
	request backingchange.MySQLInstanceAccessRequest,
	wire *agentpb.BackingChangeMySQLPrivateAccessRequest,
	ack *agentpb.BackingChangeMySQLPrivateAccessAck,
	session []keyvalue.Condition,
	at time.Time,
) error {
	var access backingchange.MySQLInstanceAccess
	var err error
	if wire.GetProve() != nil {
		access, err = delivery.changes.PrepareMySQLInstanceAccessProofReview(ctx, ref, revision, request, at)
	} else {
		access, err = delivery.changes.PrepareMySQLInstanceAccess(ctx, ref, revision, request, at)
	}
	if err != nil {
		return err
	}
	defer access.Clear()
	guards, err := keyvalue.MergeExactGuards(access.Conditions, session)
	if err != nil {
		return err
	}
	if err := delivery.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return err
	}
	review, err := delivery.review(ctx, access)
	if err != nil {
		return err
	}
	switch {
	case wire.GetReview():
		ack.Review = review
	case wire.GetPassword() != nil:
		ack.Ciphertext, err = delivery.password(ctx, wire, review, access.Credentials)
	case wire.GetProve() != nil:
		if !proto.Equal(wire.GetProve(), review.GetReference()) || len(review.GetCredentials()) == 0 {
			return invalidMySQLPrivateAccess()
		}
		request.ExpectedReview = executionplan.MySQLPrivateAccessReference(review.GetReference())
		var certificate [sha256.Size]byte
		copy(certificate[:], wire.GetObserved().GetCertificateSha256())
		ack.ProofRevision, err = delivery.commitProof(
			ctx,
			ref,
			revision,
			request,
			&backingchange.MySQLInstanceAccessProof{
				Consumers: access.ConsumersRef, ConsumerCount: len(access.Consumers), CredentialsVerified: len(access.Credentials),
				Review: request.ExpectedReview, CertificateSHA256: certificate,
			},
			guards,
			at,
		)
		return err
	}
	if err != nil {
		return err
	}
	return delivery.changes.ConfirmGrantReplay(ctx, guards)
}

func (delivery *MySQLPrivateAccessDelivery) review(ctx context.Context, access backingchange.MySQLInstanceAccess,
) (*agentpb.BackingChangeMySQLPrivateAccessReview, error) {
	digest, err := hex.DecodeString(access.ConsumersRef.SHA256)
	if err != nil {
		return nil, invalidMySQLPrivateAccess()
	}
	review := &agentpb.BackingChangeMySQLPrivateAccessReview{
		Closure: &agentpb.WorkInputReference{InputId: access.ConsumersRef.ID, Sha256: digest},
	}
	for _, selected := range access.Credentials {
		record := selected.Owner.Record
		ciphertextDigest, err := hex.DecodeString(selected.Facts.Record.CiphertextSHA256)
		if err != nil {
			return nil, invalidMySQLPrivateAccess()
		}
		credential := &agentpb.BackingChangeMySQLPrivateAccessCredential{AttachId: record.ID,
			FactsRevision: selected.Facts.Revision, CiphertextSha256: ciphertextDigest, GrantAttachIds: slices.Clone(record.GrantAttachIDs)}
		slices.Sort(credential.GrantAttachIds)
		err = delivery.facts.ResolveBackupIdentity(
			ctx,
			selected.Owner,
			selected.Facts.Record,
			func(identity backupplanning.BackupDatabaseIdentity) error {
				credential.Account, credential.Database = identity.Role, identity.Database
				return nil
			},
		)
		if err != nil {
			return nil, err
		}
		review.Credentials = append(review.Credentials, credential)
	}
	slices.SortFunc(review.Credentials, func(a, b *agentpb.BackingChangeMySQLPrivateAccessCredential) int {
		return strings.Compare(a.GetAttachId(), b.GetAttachId())
	})
	if err := executionplan.SealMySQLPrivateAccessReview(review); err != nil {
		return nil, err
	}
	return review, nil
}

func (delivery *MySQLPrivateAccessDelivery) password(
	ctx context.Context,
	wire *agentpb.BackingChangeMySQLPrivateAccessRequest,
	review *agentpb.BackingChangeMySQLPrivateAccessReview,
	credentials []backingchange.PostgresCandidateCredential,
) ([]byte, error) {
	binding, err := executionplan.MySQLPrivateAccessPasswordBinding(wire)
	if err != nil {
		return nil, err
	}
	return delivery.sealMySQLAccessPassword(ctx, wire.GetPassword(), binding, review, credentials)
}

func (delivery *MySQLPrivateAccessDelivery) sealMySQLAccessPassword(
	ctx context.Context,
	request *agentpb.BackingChangeMySQLPrivateAccessPassword,
	binding [sha256.Size]byte,
	review *agentpb.BackingChangeMySQLPrivateAccessReview,
	credentials []backingchange.PostgresCandidateCredential,
) ([]byte, error) {
	if !proto.Equal(request.GetReview(), review.GetReference()) {
		return nil, invalidMySQLPrivateAccess()
	}
	index := slices.IndexFunc(
		review.GetCredentials(),
		func(credential *agentpb.BackingChangeMySQLPrivateAccessCredential) bool {
			return credential.GetAttachId() == request.GetAttachId()
		},
	)
	source := slices.IndexFunc(credentials, func(credential backingchange.PostgresCandidateCredential) bool {
		return credential.Owner.Record.ID == request.GetAttachId()
	})
	if index < 0 || source < 0 {
		return nil, invalidMySQLPrivateAccess()
	}
	credential, selected := review.GetCredentials()[index], credentials[source]
	if credential.GetFactsRevision() != selected.Facts.Revision ||
		hex.EncodeToString(credential.GetCiphertextSha256()) != selected.Facts.Record.CiphertextSHA256 {
		return nil, invalidMySQLPrivateAccess()
	}
	var ciphertext []byte
	err := delivery.facts.ResolveStoredMySQLCandidatePassword(
		ctx,
		selected.Owner.Record,
		selected.Facts.Record,
		credential,
		func(password []byte) error {
			if ciphertext != nil || !postgrescandidateaccess.ValidGeneratedPassword(password) || ctx.Err() != nil {
				return invalidMySQLPrivateAccess()
			}
			plaintext := append(append(make([]byte, 0, len(binding)+len(password)), binding[:]...), password...)
			defer clear(plaintext)
			var err error
			ciphertext, err = ageinfra.Encrypt(request.GetRecipient(), plaintext)
			return err
		},
	)
	if err != nil || len(ciphertext) == 0 || len(ciphertext) > executionplan.MaximumMySQLPrivateAccessCiphertext {
		clear(ciphertext)
		return nil, invalidMySQLPrivateAccess()
	}
	return ciphertext, nil
}

func (delivery *MySQLPrivateAccessDelivery) commitProof(
	ctx context.Context,
	ref backingchange.AttemptRef,
	revision int64,
	request backingchange.MySQLInstanceAccessRequest,
	proof *backingchange.MySQLInstanceAccessProof,
	session []keyvalue.Condition,
	at time.Time,
) (int64, error) {
	prepared, err := delivery.changes.PrepareMySQLInstanceAccessProof(ctx, ref, revision, request, proof, at)
	if err != nil {
		return 0, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
	if err != nil {
		return 0, err
	}
	if len(prepared.Change.Mutations) == 0 {
		if err := delivery.changes.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err != nil {
			return 0, err
		}
		return prepared.ReplayRevision, nil
	}
	committed, err := delivery.queue.Commit(ctx, prepared.Change)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= request.LoaderRevision {
		return 0, invalidMySQLPrivateAccess()
	}
	return committed.Revision, nil
}

func invalidMySQLPrivateAccess() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL private access no longer matches the reviewed candidate and connections",
	)
}
