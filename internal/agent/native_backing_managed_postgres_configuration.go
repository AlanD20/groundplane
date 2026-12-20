package agent

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"io"

	"github.com/AlanD20/groundplane/internal/agent/backupconfiguration"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (exchange *nativeExchange) materializeManagedPostgresCandidateConfiguration(
	ctx context.Context,
	runtimeInput []byte,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	volumeRoot string,
	materializer backupconfiguration.ConfigFileMaterializer,
) error {
	header, reference, file, err := executionplan.ManagedPostgresRestoreConfiguration(started, bound)
	if err != nil {
		return err
	}
	found, err := composehelper.InspectManagedPostgresRestoreConfiguration(
		bound.Plan,
		*bound.ManagedEndpoint,
		bound.ManagedEndpointInput,
		started.Executor.HostID,
		volumeRoot,
		runtimeInput,
	)
	if err != nil || found {
		return err
	}
	if materializer == nil {
		return invalidManagedPostgresRecovery()
	}
	attempt, err := workexecution.EncodeAgentAttempt(started)
	if err != nil {
		return err
	}
	request := &agentpb.BackingProvisionFileRequest{
		Attempt:     attempt,
		StageId:     header.StepID(),
		Destination: header.Destination(),
	}
	delivery, err := exchange.BackingProvisionFile(ctx, request)
	if err != nil {
		clear(delivery.GetContent())
		return err
	}
	source, err := openManagedPostgresGeneratedFile(ctx, request, header, reference, file, delivery)
	if err != nil {
		return err
	}
	defer source.Close()
	if err := materializer.RunConfigRestoreFile(ctx, bound.Runtime.GetCompose().GetAuthorizedVolumeDir(), header, source, false); err != nil {
		return err
	}
	return composehelper.VerifyManagedPostgresRestoreConfiguration(
		bound.Plan,
		*bound.ManagedEndpoint,
		bound.ManagedEndpointInput,
		started.Executor.HostID,
		volumeRoot,
		runtimeInput,
	)
}

func openManagedPostgresGeneratedFile(
	ctx context.Context,
	request *agentpb.BackingProvisionFileRequest,
	header entrymaterialization.Header,
	reference *agentpb.WorkConfigurationReference,
	file *agentpb.MaterializeFile,
	delivery *agentpb.BackingProvisionFileDelivery,
) (io.ReadCloser, error) {
	defer func() {
		if delivery != nil {
			clear(delivery.Content)
			delivery.Content = nil
		}
	}()
	if ctx == nil || request.GetAttempt() == nil || reference == nil || file == nil || delivery == nil ||
		executionplan.RejectUnknown(delivery) != nil ||
		!proto.Equal(delivery.GetAttempt(), request.GetAttempt()) ||
		request.GetStageId() != header.StepID() ||
		request.GetDestination() != header.Destination() ||
		delivery.GetStageId() != header.StepID() ||
		!proto.Equal(delivery.GetConfiguration(), reference) ||
		!proto.Equal(delivery.GetFile(), file) ||
		header.Length() > entrymaterialization.MaximumContentBytes ||
		uint64(len(delivery.Content)) != header.Length() {
		return nil, invalidManagedPostgresRecovery()
	}
	digest, expected := sha256.Sum256(delivery.Content), header.Digest()
	if subtle.ConstantTimeCompare(digest[:], expected[:]) != 1 {
		return nil, invalidManagedPostgresRecovery()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	content := delivery.Content
	delivery.Content = nil
	return entrymaterialization.OwnBytes(content), nil
}
