package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backupage "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type postgresRecoveryCatalogArtifactReader interface {
	OpenAcknowledgedPostgresRecoveryArtifact(
		context.Context,
		workexecution.Identity,
		[16]byte,
		string,
		executionplan.PostgresRecoveryCatalogRequest,
	) ([]byte, error)
}

func (r *Registry) ConfigurePostgresRecoveryCatalogArtifacts(reader postgresRecoveryCatalogArtifactReader) error {
	if r == nil || reader == nil {
		return errs.New(errs.KindInternal, "PostgreSQL recovery catalog artifact authority is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.catalogArtifacts != nil {
		return errs.New(errs.KindStateConflict, "PostgreSQL recovery catalog authority is already configured")
	}
	r.catalogArtifacts = reader
	return nil
}

func sealPostgresCatalogDelivery(
	ctx context.Context,
	reader postgresRecoveryCatalogArtifactReader,
	executor workexecution.Identity,
	process [16]byte,
	recipient, volumeRoot string,
	request *agentpb.ObserveServices,
) (*agentpb.ObserveServices, error) {
	query := request.GetPostgresRecoveryCatalog()
	approved, err := executionplan.OpenPostgresRecoveryCatalogRequest(query, executor.HostID, volumeRoot)
	if err != nil {
		return nil, err
	}
	if !backupage.ValidX25519Recipient(recipient) || len(query.ProtectedArtifact) != 0 {
		return nil, observationUnavailable()
	}
	artifact, err := reader.OpenAcknowledgedPostgresRecoveryArtifact(ctx, executor, process, volumeRoot, approved)
	defer clear(artifact)
	if err != nil {
		return nil, err
	}
	plaintext, err := executionplan.BindPostgresRecoveryCatalogArtifact(
		request.RequestId,
		query,
		executor,
		process,
		artifact,
	)
	defer clear(plaintext)
	if err != nil {
		return nil, err
	}
	ciphertext, err := backupage.Encrypt(recipient, plaintext)
	if err != nil || len(ciphertext) > executionplan.MaximumPostgresRecoveryCatalogArtifactCiphertext {
		return nil, observationUnavailable()
	}
	protected := proto.CloneOf(request)
	protected.PostgresRecoveryCatalog.ProtectedArtifact = ciphertext
	return protected, ctx.Err()
}
