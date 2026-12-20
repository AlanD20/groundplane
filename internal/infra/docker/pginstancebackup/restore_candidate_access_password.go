package pginstancebackup

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type restoreCandidateAccess struct {
	executor   *Executor
	request    RestoreCandidateRequest
	launch     RestoreCandidateLaunch
	recovered  RestoreCandidateEvidence
	review     postgrescandidateaccess.Review
	plan       postgrescandidateaccess.Plan
	credential candidateCredentialState
}

type candidateCredentialState struct {
	salt [16]byte
	role string
}

func (executor *RestoreExecutor) ReconcileRestoreCandidateAccess(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, recovered RestoreCandidateEvidence, review postgrescandidateaccess.Review,
	plan postgrescandidateaccess.Plan, use postgrescandidateaccess.UseCredential,
) (postgrescandidateaccess.Proof, error) {
	candidate := &restoreCandidateAccess{executor: &executor.runtime, request: request,
		launch: launch, recovered: recovered, review: review, plan: plan}
	return plan.Reconcile(ctx, candidate, use)
}

func (candidate *restoreCandidateAccess) Observe(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
) (postgrescandidateaccess.Catalog, error) {
	return candidate.executor.InspectRestoreCandidateAccess(
		ctx,
		candidate.request,
		candidate.launch,
		candidate.recovered,
		scope,
		candidate.review,
	)
}

func (candidate *restoreCandidateAccess) Grant(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
	grant postgrescandidateaccess.Grant,
) error {
	return candidate.executor.ApplyRestoreCandidateAccessGrant(
		ctx,
		candidate.request,
		candidate.launch,
		candidate.recovered,
		scope,
		candidate.review,
		candidate.plan,
		grant,
	)
}

func (candidate *restoreCandidateAccess) InstallCredential(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
	role string,
	password []byte,
) error {
	return candidate.credential.install(ctx, scope, candidate.plan, role, password, candidate.Observe,
		func(ctx context.Context, sql []byte, expected string) error {
			return candidate.executor.candidatePasswordCommand(ctx, candidate.launch, sql, expected)
		},
		func(role string, verifier []byte) []byte {
			return fmt.Appendf(nil, candidatePasswordInstallSQL, role, verifier)
		},
	)
}

func (state *candidateCredentialState) install(ctx context.Context, scope postgrescandidateaccess.Scope,
	plan postgrescandidateaccess.Plan, role string, password []byte,
	observe func(context.Context, postgrescandidateaccess.Scope) (postgrescandidateaccess.Catalog, error),
	command func(context.Context, []byte, string) error, installSQL func(string, []byte) []byte,
) error {
	if !postgresidentity.ValidGenerated(role) || !postgrescandidateaccess.ValidGeneratedPassword(password) ||
		state.role != "" {
		return invalidCandidatePassword()
	}
	before, err := observe(ctx, scope)
	if err != nil {
		return err
	}
	if err := plan.AuthorizeCredential(before, role); err != nil {
		return err
	}
	if _, err := rand.Read(state.salt[:]); err != nil {
		return invalidCandidatePassword()
	}
	defer func() {
		if state.role == "" {
			clear(state.salt[:])
		}
	}()
	verifier, err := candidateSCRAMVerifier(password, state.salt)
	if err != nil {
		return err
	}
	defer clear(verifier)
	sql := installSQL(role, verifier)
	defer clear(sql)
	if err := command(ctx, sql, "applied"); err != nil {
		return err
	}
	after, err := observe(ctx, scope)
	if err != nil {
		return err
	}
	if err := plan.VerifyCredentialTransition(before, after, role); err != nil {
		return err
	}
	state.role = role
	return nil
}

func (candidate *restoreCandidateAccess) VerifyCredential(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
	role string,
	password []byte,
) error {
	if err := candidate.credential.verify(ctx, scope, candidate.plan, role, password, candidate.Observe,
		func(ctx context.Context, sql []byte, expected string) error {
			return candidate.executor.candidatePasswordCommand(ctx, candidate.launch, sql, expected)
		}); err != nil {
		return err
	}
	return candidate.executor.requireAccessCatalogRuntime(ctx, candidate.request, candidate.launch, candidate.recovered)
}

func (state *candidateCredentialState) verify(ctx context.Context, scope postgrescandidateaccess.Scope,
	plan postgrescandidateaccess.Plan, role string, password []byte,
	observe func(context.Context, postgrescandidateaccess.Scope) (postgrescandidateaccess.Catalog, error),
	command func(context.Context, []byte, string) error,
) error {
	if state.role != role || !postgresidentity.ValidGenerated(role) ||
		!postgrescandidateaccess.ValidGeneratedPassword(password) {
		return invalidCandidatePassword()
	}
	defer func() {
		clear(state.salt[:])
		state.role = ""
	}()
	before, err := observe(ctx, scope)
	if err != nil {
		return err
	}
	if err := plan.AuthorizeCredential(before, role); err != nil {
		return err
	}
	verifier, err := candidateSCRAMVerifier(password, state.salt)
	if err != nil {
		return err
	}
	defer clear(verifier)
	sql := fmt.Appendf(nil, candidatePasswordVerifySQL, role, verifier)
	defer clear(sql)
	return command(ctx, sql, "verified")
}

func (executor *Executor) candidatePasswordCommand(
	ctx context.Context,
	launch RestoreCandidateLaunch,
	sql []byte,
	expected string,
) error {
	// No command-line, environment or output carries either the password or its
	// verifier. The private candidate loads an empty configuration and disables
	// Docker logs. The SQL also turns off statement logging for this session.
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: []string{"--host=" + localDockerSocket, "container", "exec", "-i", "--user=70:70",
			"--env=PGOPTIONS=-c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path= -c search_path=pg_catalog",
			launch.ContainerID, "/usr/local/bin/psql", "--host=" + restoreSocketDirectory, "--username=postgres",
			"--dbname=postgres", "--no-password", "--no-psqlrc", "--quiet", "--tuples-only", "--no-align",
			"--set=ON_ERROR_STOP=1"},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: sql, Timeout: inspectionTime, CaptureLimitBytes: 1024,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if err != nil || result.ExitCode != 0 || !bytes.Equal(bytes.TrimSpace(result.Stdout), []byte(expected)) {
		return invalidCandidatePassword()
	}
	return nil
}

func candidateSCRAMVerifier(password []byte, salt [16]byte) ([]byte, error) {
	const iterations = 4096
	derived, err := pbkdf2.Key(sha256.New, string(password), salt[:], iterations, sha256.Size)
	if err != nil {
		return nil, invalidCandidatePassword()
	}
	defer clear(derived)
	client := hmac.New(sha256.New, derived)
	_, _ = client.Write([]byte("Client Key"))
	clientKey := client.Sum(nil)
	defer clear(clientKey)
	stored := sha256.Sum256(clientKey)
	defer clear(stored[:])
	server := hmac.New(sha256.New, derived)
	_, _ = server.Write([]byte("Server Key"))
	serverKey := server.Sum(nil)
	defer clear(serverKey)
	verifier := fmt.Appendf(nil, "SCRAM-SHA-256$%d:", iterations)
	verifier = base64.StdEncoding.AppendEncode(verifier, salt[:])
	verifier = append(verifier, '$')
	verifier = base64.StdEncoding.AppendEncode(verifier, stored[:])
	verifier = append(verifier, ':')
	return base64.StdEncoding.AppendEncode(verifier, serverKey), nil
}

func invalidCandidatePassword() error {
	return errs.New(
		errs.KindStateConflict,
		"private PostgreSQL candidate could not verify the exact reviewed credential",
	)
}
