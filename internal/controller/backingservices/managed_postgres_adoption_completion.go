package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type compileManagedPostgresAdoptionDesired func(context.Context, workqueue.ResumeView,
	backingrecords.ManagedPostgresAdoptionAssignmentSnapshot, string,
) (backingrecords.ManagedPostgresAdoptionPublication, error)

func (owner *InstanceRestoreWork) ConfigureManagedPostgresAdoptionDesired(
	compiler compileManagedPostgresAdoptionDesired,
) error {
	if owner == nil || compiler == nil || owner.managedAdoptionDesired != nil {
		return invalidManagedPostgresAdoptionAdmission()
	}
	owner.managedAdoptionDesired = compiler
	return nil
}

func (owner *InstanceRestoreWork) completeManagedPostgresAdoptionRuntime(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error) {
	if owner.managedAdoptionDesired == nil {
		return nil, invalidManagedPostgresAdoptionAdmission()
	}
	attempt, proof, err := executionplan.OpenManagedPostgresAdoptionCompletion(request, auth.Identity())
	if err != nil {
		return nil, err
	}
	defer clear(proof.EnvoyReadback)
	ledger := owner.managedAdoptionFence
	view, err := ledger.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, auth.Identity())
	if err != nil {
		return nil, err
	}
	ref := backingrecords.ManagedPostgresAdoptionAttempt{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
	}
	var compiled backingrecords.ManagedPostgresAdoptionPublication
	if view.Attempt.Attempt.FinishedAt == nil {
		current, approved, err := ledger.backings.ReadManagedPostgresAdoptionCompletionAssignment(
			ctx,
			ledger.queue,
			auth,
			ref,
			ledger.volumeRoot,
		)
		if err != nil {
			return nil, err
		}
		defer approved.Clear()
		compiled, err = owner.managedAdoptionDesired(ctx, current, approved, ledger.volumeRoot)
		if err != nil {
			return nil, err
		}
		defer clear(compiled.Projection.ComposeArtifact)
		defer clear(compiled.ProxyArtifact)
		defer keyvalue.ClearMutationValues(compiled.Desired.Mutations)
	}
	observed := backingrecords.ManagedPostgresAdoptionCompletion{EnvoyReadback: proof.EnvoyReadback,
		BackingManagedPostgresAdoptionRuntime: environmentprojection.BackingManagedPostgresAdoptionRuntime{
			Topology: proof.Topology, Primary: proof.Primary, StableAlias: proof.StableAlias, ProxyArtifact: proof.ProxyArtifact,
			FenceRevision: proof.FenceRevision, FenceEvidence: proof.FenceEvidence,
			RuntimeRevision: proof.RuntimeRevision, RuntimeEvidence: proof.RuntimeEvidence,
		}}
	revision, evidence, err := ledger.backings.PublishManagedPostgresAdoptionCompletion(
		ctx,
		ledger.queue,
		auth,
		ref,
		observed,
		compiled,
		ledger.volumeRoot,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresAdoptionRuntimeReceipt(request, evidence, revision), nil
}
