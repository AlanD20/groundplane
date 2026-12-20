package backingservices

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (service *WorkReports) checkpointManagedPostgresProvision(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingProvisionCheckpointRequest,
) (*agentpb.BackingProvisionCheckpointAck, error) {
	if request == nil || request.ManagedPostgres == nil || len(request.Progress) != 0 ||
		executionplan.RejectUnknown(request) != nil {
		return nil, errs.New(errs.KindValidationFailed, "Managed PostgreSQL requires one exact installation effect")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := service.reportView(ctx, authorization, request.Attempt, true)
	if err != nil {
		return nil, err
	}
	effect := request.ManagedPostgres
	stage := backingprovision.ManagedPostgresStage(effect.Stage)
	at := time.Now().UTC()
	var change workqueue.Change
	ack := &agentpb.ManagedPostgresProvisionEffectAck{Accepted: proto.CloneOf(effect)}
	if effect.Observation == nil {
		dispatch, err := service.records.PrepareManagedPostgresDispatch(ctx, view, stage, at)
		if err != nil {
			return nil, err
		}
		change = dispatch.Change
		ack.AdmittedAtUnixNano = dispatch.Grant.AdmittedAt.UnixNano()
		ack.ReplayOnly, ack.GrantRevision = dispatch.ReplayRevision > 0, dispatch.ReplayRevision
		ack.Recorded = backingprovision.EncodeManagedPostgresObservation(dispatch.Observation)
	} else {
		observation := backingprovision.DecodeManagedPostgresObservation(stage, effect.Observation)
		change, err = service.records.PrepareManagedPostgresObservation(ctx, view, observation, at)
		if err != nil {
			return nil, err
		}
		ack.ReplayOnly, ack.GrantRevision = true, observation.GrantRevision
		ack.Recorded = proto.CloneOf(effect.Observation)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if len(change.Mutations) == 0 {
		if err := service.authorizeManagedPostgresProvisionRead(ctx, view, change.Conditions, session); err != nil {
			return nil, err
		}
		return &agentpb.BackingProvisionCheckpointAck{
			Attempt:         proto.CloneOf(request.Attempt),
			ManagedPostgres: ack,
		}, nil
	}
	result, err := service.queue.Commit(ctx, workqueue.Change{Conditions: session}, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return nil, err
	}
	if !result.Succeeded {
		return nil, errs.New(
			errs.KindExecutionWriteContention,
			"Managed PostgreSQL installation authority changed before acknowledgement",
		)
	}
	if !ack.ReplayOnly {
		ack.GrantRevision = result.Revision
	}
	return &agentpb.BackingProvisionCheckpointAck{Attempt: proto.CloneOf(request.Attempt), ManagedPostgres: ack}, nil
}

func (service *WorkReports) loadManagedPostgresProvisionFile(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingProvisionFileRequest,
) (*agentpb.BackingProvisionFileDelivery, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := service.reportView(ctx, authorization, request.Attempt, true)
	if err != nil {
		return nil, err
	}
	guarded, err := service.records.ReadManagedPostgresBootstrapGrant(ctx, view, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	input, _, err := service.records.Load(ctx, view.Work)
	if err != nil {
		return nil, err
	}
	defer clear(input.Wire)
	plan, reference, err := input.ManagedPostgresProcedure()
	if err != nil || reference != view.Attempt.Attempt.Input {
		return nil, invalidBackingDelivery()
	}
	header, descriptor, err := backingprovision.ManagedPostgresBootstrapFile(view.Attempt.Attempt, plan)
	if err != nil || header.StepID() != request.StageId || header.Destination() != request.Destination {
		return nil, invalidBackingDelivery()
	}
	files, err := service.records.LoadConfiguration(ctx, view.Work)
	if err != nil || len(files) != 1 {
		return nil, invalidBackingDelivery()
	}
	configuration := input.Managed.Configuration
	digest, err := hex.DecodeString(configuration.SHA256)
	if err != nil {
		return nil, err
	}
	return service.deliverCapturedBackingFile(ctx, request, files[0], header, &agentpb.WorkConfigurationReference{
		ConfigurationId: configuration.ID, EnvironmentId: configuration.EnvironmentID, Generation: configuration.Generation, Sha256: digest,
	}, descriptor, func() error {
		return service.authorizeManagedPostgresProvisionRead(ctx, view, guarded.Conditions, session)
	})
}

func (service *WorkReports) authorizeManagedPostgresProvisionRead(ctx context.Context, view workqueue.ResumeView,
	conditions, session []keyvalue.Condition,
) error {
	guards, err := keyvalue.MergeExactGuards(conditions, session)
	if err != nil {
		return err
	}
	return service.authorizeCapturedFileRead(ctx, view.Attempt.Attempt.Deadline, guards)
}
