package agent

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (session *backingChangeSession) prepareManagedPostgresDirectories(
	ctx context.Context,
	attempt workexecution.Attempt,
	wire []byte,
) (backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	stage := backingprovision.ManagedPrepareDirectories
	grant, err := session.native.admitManagedPostgresProvision(ctx, attempt, stage)
	if err != nil {
		return zero, err
	}
	if grant.recorded != nil {
		if !grant.recorded.Storage.Valid() {
			return zero, invalidManagedPostgresProvisionAck()
		}
		return grant.recorded.Storage, nil
	}
	storage, err := composehelper.PrepareManagedPostgresProvisionDirectories(
		ctx,
		session.volumeRoot,
		attempt,
		attempt.Executor,
		wire,
		grant.replayOnly,
	)
	if err != nil {
		return zero, managedPostgresLocalFailure(err)
	}
	if err := session.native.reportManagedPostgresProvision(ctx, attempt, backingprovision.ManagedPostgresObservation{
		Stage: stage, GrantRevision: grant.revision, ObservedAt: time.Now().UTC(), Storage: storage,
	}); err != nil {
		return zero, err
	}
	return storage, nil
}

func (session *backingChangeSession) materializeManagedPostgresBootstrap(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision,
	reference *agentpb.WorkConfigurationReference,
) error {
	header, descriptor, err := backingprovision.ManagedPostgresBootstrapFile(attempt, plan)
	if err != nil {
		return err
	}
	digest := header.Digest()
	contentHash := hex.EncodeToString(digest[:])
	stage := backingprovision.ManagedWriteConfiguration
	grant, err := session.native.admitManagedPostgresProvision(ctx, attempt, stage)
	if err != nil {
		return err
	}
	if grant.recorded != nil {
		if grant.recorded.ContentSHA256 != contentHash {
			return invalidManagedPostgresProvisionAck()
		}
		return nil
	}
	volumeDir, err := composehelper.ManagedPostgresProvisionVolumeDirectory(plan)
	if err != nil {
		return err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return err
	}
	request := &agentpb.BackingProvisionFileRequest{
		Attempt: identity, StageId: header.StepID(), Destination: header.Destination(), ManagedPostgresProvision: true,
	}
	delivery, err := session.native.BackingProvisionFile(ctx, request)
	if err != nil {
		clear(delivery.GetContent())
		return err
	}
	source, err := openManagedPostgresGeneratedFile(ctx, request, header, reference, descriptor, delivery)
	if err != nil {
		return err
	}
	defer source.Close()
	if err := session.materializer.RunConfigRestoreFile(ctx, volumeDir, header, source, grant.replayOnly); err != nil {
		return managedPostgresLocalFailure(err)
	}
	return session.native.reportManagedPostgresProvision(ctx, attempt, backingprovision.ManagedPostgresObservation{
		Stage: stage, GrantRevision: grant.revision, ObservedAt: time.Now().UTC(), ContentSHA256: contentHash,
	})
}
