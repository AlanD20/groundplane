package pginstancebackup

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
)

type logicalRestoreCandidateAccess struct {
	executor   *Executor
	request    RestoreCandidateRequest
	verified   LogicalRestoreCandidateResult
	program    []string
	database   string
	owner      string
	review     postgrescandidateaccess.Review
	plan       postgrescandidateaccess.Plan
	credential candidateCredentialState
}

// ReconcileLogicalRestoreCandidateAccess installs only the retained reviewed
// credentials in the verified private cluster. Additional approved users
// receive their reviewed grant without reconstructing the databases they once
// owned. It cannot reach a serving endpoint or change database ownership.
func (executor *RestoreExecutor) ReconcileLogicalRestoreCandidateAccess(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	verified LogicalRestoreCandidateResult,
	scope postgrescandidateaccess.Scope,
	review postgrescandidateaccess.Review,
	use postgrescandidateaccess.UseCredential,
) (postgrescandidateaccess.Proof, error) {
	var zero postgrescandidateaccess.Proof
	if ctx == nil || executor == nil || use == nil {
		return zero, invalidCandidateAccessCatalog()
	}
	ctx, cancel := context.WithDeadline(ctx, request.Attempt.Deadline)
	defer cancel()
	private, expected, err := request.open(ctx)
	if err != nil {
		return zero, err
	}
	if err := validateLogicalRestoreResult(private, expected, verified); err != nil {
		return zero, err
	}
	logical := request.Artifact.GetPostgresLogicalReplacement()
	database, owner := logical.GetDatabaseName(), logical.GetDatabaseRole()
	if scope.GrantRevision != request.GrantRevision || scope.ContainerID != verified.Runtime.ContainerID ||
		scope.ContainerStartedAtUnixNano != verified.Runtime.StartedAt.UnixNano() || review.SelectedDatabase != database ||
		!slices.ContainsFunc(review.Credentials, func(credential postgrescandidateaccess.Credential) bool {
			return credential.Database == database && credential.Role == owner
		}) || len(review.Consumers) != len(logical.GetRetainedConsumerAttachIds()) {
		return zero, invalidCandidateAccessCatalog()
	}
	for index, consumer := range review.Consumers {
		if consumer.AttachID != logical.GetRetainedConsumerAttachIds()[index] {
			return zero, invalidCandidateAccessCatalog()
		}
	}
	plan, err := postgrescandidateaccess.Open(request.Plan, request.Attempt, request.Effect, scope, review)
	if err != nil {
		return zero, err
	}
	candidate := &logicalRestoreCandidateAccess{executor: &executor.runtime, request: private, verified: verified,
		program: logicalRestoreProgram(database, owner), database: database, owner: owner, review: review, plan: plan}
	if err := candidate.initializeRetainedRoles(ctx); err != nil {
		return zero, err
	}
	return plan.Reconcile(ctx, candidate, use)
}

func (candidate *logicalRestoreCandidateAccess) Observe(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
) (postgrescandidateaccess.Catalog, error) {
	var zero postgrescandidateaccess.Catalog
	if err := candidate.requireRuntime(ctx); err != nil {
		return zero, err
	}
	catalog, err := readCandidateAccessCatalog(ctx, scope, candidate.review, candidate.query)
	if err != nil {
		return zero, err
	}
	if !candidate.matchesSelectedDatabase(catalog.Databases) {
		return zero, invalidCandidateAccessCatalog()
	}
	if err := candidate.requireRuntime(ctx); err != nil {
		return zero, err
	}
	return catalog, nil
}

func (candidate *logicalRestoreCandidateAccess) Grant(ctx context.Context, scope postgrescandidateaccess.Scope,
	grant postgrescandidateaccess.Grant,
) error {
	if grant.Database != candidate.database || grant.DatabaseOwner != candidate.owner ||
		grant.Role == candidate.owner ||
		!postgresidentity.ValidGenerated(grant.Role) ||
		grant.Database != grant.DatabaseOwner {
		return invalidPrivateCandidateGrant()
	}
	before, err := candidate.Observe(ctx, scope)
	if err != nil {
		return err
	}
	missing, err := candidate.plan.AuthorizeGrant(before, grant)
	if err != nil || !missing {
		return err
	}
	query := strings.NewReplacer("__database__", grant.Database, "__role__", grant.Role).
		Replace(candidateAccessGrantSQL)
	output, err := candidate.query(ctx, grant.Database, query)
	defer clear(output)
	if err != nil {
		return err
	}
	if !bytes.Equal(bytes.TrimSpace(output), []byte("granted")) {
		return invalidPrivateCandidateGrant()
	}
	after, err := candidate.Observe(ctx, scope)
	if err != nil {
		return err
	}
	return candidate.plan.VerifyGrantTransition(before, after, grant)
}

func (candidate *logicalRestoreCandidateAccess) InstallCredential(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
	role string,
	password []byte,
) error {
	return candidate.credential.install(
		ctx,
		scope,
		candidate.plan,
		role,
		password,
		candidate.Observe,
		candidate.passwordCommand,
		func(role string, verifier []byte) []byte {
			return fmt.Appendf(
				nil,
				logicalCandidatePasswordInstallSQL,
				role,
				verifier,
				candidate.database,
				candidate.owner,
			)
		},
	)
}

func (candidate *logicalRestoreCandidateAccess) VerifyCredential(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
	role string,
	password []byte,
) error {
	if err := candidate.credential.verify(ctx, scope, candidate.plan, role, password, candidate.Observe, candidate.passwordCommand); err != nil {
		return err
	}
	return candidate.requireRuntime(ctx)
}

func (candidate *logicalRestoreCandidateAccess) passwordCommand(
	ctx context.Context,
	sql []byte,
	expected string,
) error {
	return candidate.executor.candidatePasswordCommand(ctx, candidate.verified.Start.Launch, sql, expected)
}

func (candidate *logicalRestoreCandidateAccess) query(ctx context.Context, database, query string) ([]byte, error) {
	if database != "postgres" && database != candidate.database {
		return nil, invalidCandidateAccessCatalog()
	}
	return candidate.executor.restoreCandidateAccessQuery(ctx, candidate.verified.Start.Launch, database, query)
}

func (candidate *logicalRestoreCandidateAccess) matchesSelectedDatabase(
	databases []postgrescandidateaccess.Database,
) bool {
	return len(databases) == 1 && databases[0].Name == candidate.database && databases[0].Owner == candidate.owner &&
		databases[0].AllowConnections
}

func (candidate *logicalRestoreCandidateAccess) requireRuntime(ctx context.Context) error {
	start, runtime := candidate.verified.Start, candidate.verified.Runtime
	observed, err := candidate.executor.observeLogicalRestoreCandidate(ctx, candidate.request, start, candidate.program)
	if err != nil {
		return err
	}
	if !observed.State.Running || observed.State.Status != "running" ||
		!observed.State.StartedAt.Equal(runtime.StartedAt) {
		return invalidCandidateAccessCatalog()
	}
	storage, err := candidate.executor.restoreCandidateStorage(ctx, candidate.request, start.Launch)
	if err != nil {
		return err
	}
	if storage != runtime.Storage {
		return invalidCandidateAccessCatalog()
	}
	return nil
}
