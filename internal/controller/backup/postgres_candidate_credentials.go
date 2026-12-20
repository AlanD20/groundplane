package backup

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const postgresCandidatePasswordFact = "pg_PASSWORD"

type postgresCandidateIdentityResolver interface {
	ResolveBackupIdentity(context.Context, keyvalue.Versioned[attachments.Record], attachments.EncryptedFacts,
		func(backupplanning.BackupDatabaseIdentity) error) error
}

type PostgresCandidateCredentialSelector struct {
	queue      *workqueue.Repository
	changes    *backingchange.Repository
	identities postgresCandidateIdentityResolver
}

func NewPostgresCandidateCredentialSelector(queue *workqueue.Repository, changes *backingchange.Repository,
	identities postgresCandidateIdentityResolver,
) (*PostgresCandidateCredentialSelector, error) {
	if queue == nil || changes == nil || identities == nil {
		return nil, errs.New(errs.KindInternal, "PostgreSQL candidate credential selection is unavailable")
	}
	return &PostgresCandidateCredentialSelector{queue: queue, changes: changes, identities: identities}, nil
}

// PostgresCandidateCredentialReview is the non-secret projection of the
// approved closure for the exact isolated PostgreSQL generation.
type PostgresCandidateCredentialReview struct {
	Scope  postgrescandidateaccess.Scope
	Review postgrescandidateaccess.Review
}

// PostgresCandidatePasswordSlot is a Controller-only source reference. The
// eventual delivery must join all Conditions into its protected grant before
// opening the one selected envelope at ReadRevision.
type PostgresCandidatePasswordSlot struct {
	Scope         postgrescandidateaccess.Scope
	Generation    postgrescandidateaccess.Generation
	OwnerRevision int64
	ReadRevision  int64
	FactKey       string
	Conditions    []keyvalue.Condition
}

func (selector *PostgresCandidateCredentialSelector) Review(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeLaunchRequest,
) (PostgresCandidateCredentialReview, error) {
	captured, err := selector.capture(ctx, authorization, request, nil)
	return captured.review, err
}

func (selector *PostgresCandidateCredentialSelector) SelectSlot(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeLaunchRequest,
	scope postgrescandidateaccess.Scope, generation postgrescandidateaccess.Generation,
) (PostgresCandidatePasswordSlot, error) {
	captured, err := selector.capture(ctx, authorization, request, nil)
	if err != nil {
		return PostgresCandidatePasswordSlot{}, err
	}
	return captured.slot(scope, generation)
}

type postgresCandidateCredentialCapture struct {
	review         PostgresCandidateCredentialReview
	ownerRevisions map[postgrescandidateaccess.Generation]int64
	readRevision   int64
	conditions     []keyvalue.Condition
}

func (captured postgresCandidateCredentialCapture) slot(scope postgrescandidateaccess.Scope,
	generation postgrescandidateaccess.Generation,
) (PostgresCandidatePasswordSlot, error) {
	ownerRevision := captured.ownerRevisions[generation]
	if scope != captured.review.Scope || ownerRevision <= 0 {
		return PostgresCandidatePasswordSlot{}, invalidPostgresCandidateCredential()
	}
	return PostgresCandidatePasswordSlot{Scope: scope, Generation: generation, OwnerRevision: ownerRevision,
		ReadRevision: captured.readRevision, FactKey: postgresCandidatePasswordFact, Conditions: slices.Clone(captured.conditions)}, nil
}

func (selector *PostgresCandidateCredentialSelector) capture(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeLaunchRequest,
	use func(context.Context, postgresCandidateCredentialCapture, []backingchange.PostgresCandidateCredential) error,
) (postgresCandidateCredentialCapture, error) {
	var zero postgresCandidateCredentialCapture
	if selector == nil || ctx == nil || request == nil || !request.GetLookup() ||
		executionplan.RejectUnknown(request) != nil {
		return zero, invalidPostgresCandidateCredential()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return zero, err
	}
	claimed, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), authorization.Identity())
	if err != nil {
		return zero, err
	}
	view, err := selector.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return zero, err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Attempt.Attempt.StartedAt == nil {
		return zero, invalidPostgresCandidateCredential()
	}
	ctx, cancel := context.WithDeadline(ctx, view.Attempt.Attempt.Deadline)
	defer cancel()
	ref := backingchange.AttemptRef{
		TaskID:    claimed.TaskID,
		WorkID:    claimed.WorkItemID,
		AttemptID: claimed.ID,
		Executor:  claimed.Executor,
	}
	authority, err := selector.changes.PreparePostgresCandidateCredentialAuthority(ctx, ref,
		view.Work.ReadRevision, request, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	defer authority.Access.Clear()
	conditions, err := keyvalue.MergeExactGuards(authority.Access.Conditions, session)
	if err != nil {
		return zero, err
	}
	if err := selector.changes.ConfirmGrantReplay(ctx, conditions); err != nil {
		return zero, err
	}
	captured, err := projectPostgresCandidateCredentials(ctx, selector.identities, authority, view.Work.ReadRevision)
	if err != nil {
		return zero, err
	}
	captured.conditions = conditions
	if use != nil {
		if err := use(ctx, captured, authority.Access.Credentials); err != nil {
			return zero, err
		}
	}
	if err := selector.changes.ConfirmGrantReplay(ctx, conditions); err != nil {
		return zero, err
	}
	if !time.Now().Before(authority.Access.Attempt.Deadline) {
		return zero, invalidPostgresCandidateCredential()
	}
	return captured, nil
}

func projectPostgresCandidateCredentials(ctx context.Context, identities postgresCandidateIdentityResolver,
	authority backingchange.PostgresCandidateCredentialAuthority, revision int64,
) (postgresCandidateCredentialCapture, error) {
	var zero postgresCandidateCredentialCapture
	access := authority.Access
	if access.Attempt.Validate() != nil || authority.RecoveryRevision <= access.GrantRevision ||
		authority.RecoveryRevision > revision {
		return zero, invalidPostgresCandidateCredential()
	}
	var selectedDatabase string
	if authority.Plan.Operation == change.ReplaceWithDatabase {
		selectedDatabase = authority.Plan.Database
		if selectedDatabase == "" || access.LogicalOwnerRole == "" {
			return zero, invalidPostgresCandidateCredential()
		}
	}
	review, ownerRevisions, err := projectPostgresConsumers(ctx, identities, authority.Plan.Consumers,
		access, revision, selectedDatabase)
	if err != nil {
		return zero, err
	}
	if selectedDatabase != "" &&
		!slices.ContainsFunc(review.Credentials, func(credential postgrescandidateaccess.Credential) bool {
			return credential.Database == selectedDatabase && credential.Role == access.LogicalOwnerRole
		}) {
		return zero, invalidPostgresCandidateCredential()
	}
	attempt := access.Attempt
	id := ids.DeriveAt(ids.KindPlan, attempt.AssignedAt, attempt.ID, "postgres-candidate-access-review")
	reference, err := postgrescandidateaccess.CaptureReview(id, review)
	if err != nil {
		return zero, err
	}
	scope := postgrescandidateaccess.Scope{
		TaskID: attempt.TaskID, AttemptID: attempt.ID, HostID: attempt.Executor.HostID, PointID: authority.Plan.RecoveryPoint,
		VolumeID: authority.Plan.CandidateVolume, ContainerID: authority.Recovery.ContainerID,
		ContainerStartedAtUnixNano: authority.Recovery.StartedAt.UnixNano(), GrantRevision: access.GrantRevision,
		Plan: attempt.Input, Review: reference,
	}
	if _, err := postgrescandidateaccess.Open(authority.Plan, attempt, access.Effect, scope, review); err != nil {
		return zero, err
	}
	return postgresCandidateCredentialCapture{
		review:         PostgresCandidateCredentialReview{Scope: scope, Review: review},
		ownerRevisions: ownerRevisions, readRevision: revision,
	}, nil
}

func projectPostgresReviewedConsumers(ctx context.Context, identities postgresCandidateIdentityResolver,
	closure workexecution.Input, access backingchange.PostgresCandidateAccess, revision int64,
) (postgrescandidateaccess.Review, map[postgrescandidateaccess.Generation]int64, error) {
	return projectPostgresConsumers(ctx, identities, closure, access, revision, "")
}

func projectPostgresConsumers(ctx context.Context, identities postgresCandidateIdentityResolver,
	closure workexecution.Input, access backingchange.PostgresCandidateAccess, revision int64, selectedDatabase string,
) (postgrescandidateaccess.Review, map[postgrescandidateaccess.Generation]int64, error) {
	review := postgrescandidateaccess.Review{Closure: closure,
		Consumers:        make([]postgrescandidateaccess.Consumer, 0, len(access.Consumers)),
		Credentials:      make([]postgrescandidateaccess.Credential, 0, len(access.Credentials)),
		SelectedDatabase: selectedDatabase}
	ownerRevisions := make(map[postgrescandidateaccess.Generation]int64, len(access.Credentials))
	for _, consumer := range access.Consumers {
		review.Consumers = append(review.Consumers, postgrescandidateaccess.Consumer{
			AttachID: consumer.AttachID, CredentialAttachID: consumer.CredentialAttachID,
		})
	}
	for _, credential := range access.Credentials {
		projected, err := projectPostgresCandidateCredential(
			ctx,
			identities,
			credential,
			revision,
			selectedDatabase != "",
		)
		if err != nil {
			return postgrescandidateaccess.Review{}, nil, err
		}
		ownerRevisions[projected.Generation] = credential.Owner.Revision
		review.Credentials = append(review.Credentials, projected)
	}
	if selectedDatabase != "" {
		var ownerID string
		for _, credential := range review.Credentials {
			if credential.Database == selectedDatabase {
				ownerID = credential.Generation.AttachID
			}
		}
		if ownerID == "" {
			return postgrescandidateaccess.Review{}, nil, invalidPostgresCandidateCredential()
		}
		for index := range review.Credentials {
			credential := &review.Credentials[index]
			credential.GrantAttachIDs = slices.DeleteFunc(
				credential.GrantAttachIDs,
				func(id string) bool { return id != ownerID },
			)
		}
	}
	return review, ownerRevisions, nil
}

func projectPostgresCandidateCredential(ctx context.Context, identities postgresCandidateIdentityResolver,
	credential backingchange.PostgresCandidateCredential, revision int64, logical bool,
) (postgrescandidateaccess.Credential, error) {
	var zero postgrescandidateaccess.Credential
	owner, facts := credential.Owner, credential.Facts
	var passwordGrantID string
	if access := owner.Record.PostgresReplacementAccess; access != nil &&
		access.Disposition == attachments.PostgresReplacementGrantOnly {
		passwordGrantID = access.SelectedDatabaseID
	}
	if attachments.ValidateAttachVersion(owner) != nil || !owner.Record.OwnsCredential() ||
		owner.ReadRevision != revision || facts.ReadRevision != revision || facts.Revision <= 0 ||
		facts.Revision > revision || facts.Record.AttachID != owner.Record.ID ||
		!hasPostgresCandidatePassword(owner.Record.FactSets, passwordGrantID) {
		return zero, invalidPostgresCandidateCredential()
	}
	grants := make([]string, 0, len(credential.Grants))
	for _, grant := range credential.Grants {
		grants = append(grants, grant.Record.ID)
	}
	if !logical && !slices.Equal(grants, owner.Record.GrantAttachIDs) ||
		logical &&
			slices.ContainsFunc(
				grants,
				func(id string) bool { return !slices.Contains(owner.Record.GrantAttachIDs, id) },
			) {
		return zero, invalidPostgresCandidateCredential()
	}
	var selected backupplanning.BackupDatabaseIdentity
	calls := 0
	err := identities.ResolveBackupIdentity(
		ctx,
		owner,
		facts.Record,
		func(identity backupplanning.BackupDatabaseIdentity) error {
			calls++
			selected = identity
			return nil
		},
	)
	if err != nil {
		return zero, err
	}
	if calls != 1 || selected.GrantAttachID != passwordGrantID ||
		passwordGrantID != "" && (selected.GrantDatabase == "" || !slices.Contains(grants, passwordGrantID)) {
		return zero, invalidPostgresCandidateCredential()
	}
	return postgrescandidateaccess.Credential{
		Generation: postgrescandidateaccess.Generation{AttachID: owner.Record.ID, Revision: facts.Revision,
			CiphertextSHA256: facts.Record.CiphertextSHA256},
		Role: selected.Role, Database: selected.Database, GrantAttachIDs: grants, GrantOnlyDatabase: selected.GrantDatabase,
	}, nil
}

func hasPostgresCandidatePassword(sets []attachments.FactSetMetadata, grantID string) bool {
	for _, set := range sets {
		if set.GrantAttachID == grantID {
			return slices.Contains(
				set.Facts,
				attachments.FactDefinition{Key: postgresCandidatePasswordFact, Secret: true},
			)
		}
	}
	return false
}

func invalidPostgresCandidateCredential() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL candidate password slot differs from its reviewed credential generation",
	)
}
