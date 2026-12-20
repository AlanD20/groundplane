package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backupage "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresRecoveryCatalogArtifactReader reopens the currently acknowledged
// protected applied artifact for the exact runtime and intent in the request.
// The reader must reject stale or absent authority. Any returned bytes are
// owned by the caller and erased when the single catalog read settles.
type PostgresRecoveryCatalogArtifactReader interface {
	OpenAcknowledgedPostgresRecoveryArtifact(
		context.Context,
		executionplan.PostgresRecoveryCatalogRequest,
	) ([]byte, error)
}

type postgresCatalogObserver struct {
	artifacts       PostgresRecoveryCatalogArtifactReader
	runner          runner.Runner
	sealingIdentity string
	executor        workexecution.Identity
	process         [16]byte
}

func (observer postgresCatalogObserver) openConnection(auth *agentpb.Authenticate) (postgresCatalogObserver, error) {
	if observer.runner != nil {
		key, err := backupage.GenerateKeypair()
		if err != nil {
			return postgresCatalogObserver{}, err
		}
		auth.PostgresCatalogRecipient = key.Recipient
		observer.sealingIdentity = key.Identity
	}
	return observer, nil
}

func (observer postgresCatalogObserver) bind(
	executor workexecution.Identity,
	process [16]byte,
) postgresCatalogObserver {
	observer.executor, observer.process = executor, process
	return observer
}

// SetPostgresRecoveryCatalogObserver installs a protected source for catalog
// observation. With no local reader, only authenticated sealed delivery can
// supply the protected bytes.
func (c *Client) SetPostgresRecoveryCatalogObserver(
	artifacts PostgresRecoveryCatalogArtifactReader,
	taskRunner runner.Runner,
) error {
	if c == nil || taskRunner == nil {
		return errs.New(
			errs.KindValidationFailed,
			"PostgreSQL recovery catalog requires a protected artifact reader and runtime observer",
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.postgresCatalog.runner != nil {
		return errs.New(errs.KindStateConflict, "PostgreSQL recovery catalog observer is already configured or started")
	}
	c.postgresCatalog = postgresCatalogObserver{artifacts: artifacts, runner: taskRunner}
	return nil
}

func (observer postgresCatalogObserver) observe(
	ctx context.Context,
	hostID, volumeRoot string,
	request *agentpb.ObserveServices,
) (
	*agentpb.ServiceObservationResult, error,
) {
	query := request.GetPostgresRecoveryCatalog()
	if observer.runner == nil || observer.artifacts == nil && len(query.GetProtectedArtifact()) == 0 {
		return unavailableObservation(request), nil
	}
	approved, err := executionplan.OpenPostgresRecoveryCatalogRequest(query, hostID, volumeRoot)
	if err != nil {
		return nil, err
	}
	if approved.ManagedAdoptionConsumerSubnet.IsValid() && len(query.GetProtectedArtifact()) == 0 {
		return unavailableObservation(request), nil
	}
	artifact, err := observer.openArtifact(ctx, request, approved)
	defer clear(artifact)
	if err != nil {
		return nil, err
	}
	if approved.ManagedAdoptionConsumerSubnet.IsValid() {
		return observer.observeManagedPostgresAdoption(ctx, volumeRoot, request, approved, artifact)
	}
	observation, err := composehelper.ObservePostgresRecoveryCatalog(
		ctx,
		observer.runner,
		composehelper.PostgresRecoveryCatalogInput{
			VolumeRoot: volumeRoot, PostgresRecoveryCatalogTarget: approved.Target, AppliedArtifact: artifact,
		},
	)
	if err != nil {
		return nil, err
	}
	result, err := executionplan.EncodePostgresRecoveryCatalogResult(request.RequestId, query, observation)
	if err != nil {
		return nil, err
	}
	return &agentpb.ServiceObservationResult{RequestId: request.RequestId, PostgresRecoveryCatalog: result}, nil
}

func (observer postgresCatalogObserver) openArtifact(ctx context.Context, request *agentpb.ObserveServices,
	approved executionplan.PostgresRecoveryCatalogRequest,
) ([]byte, error) {
	query := request.GetPostgresRecoveryCatalog()
	if len(query.GetProtectedArtifact()) == 0 {
		return observer.artifacts.OpenAcknowledgedPostgresRecoveryArtifact(ctx, approved)
	}
	plaintext, err := backupage.Decrypt(observer.sealingIdentity, query.ProtectedArtifact)
	if err != nil {
		clear(plaintext)
		return nil, errs.New(errs.KindRequestUnavailable, "PostgreSQL recovery catalog artifact could not be opened")
	}
	artifact, err := executionplan.OpenBoundPostgresRecoveryCatalogArtifact(
		request.RequestId,
		query,
		observer.executor,
		observer.process,
		plaintext,
	)
	if err != nil {
		clear(plaintext)
		return nil, err
	}
	return artifact, nil
}
