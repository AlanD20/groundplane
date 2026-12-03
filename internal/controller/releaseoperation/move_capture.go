package releaseoperation

import (
	"context"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	ingressrecords "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const serviceMoveRoute = "/services/{id}/move"

// ServiceMoveInput fixes the reviewed serving Release and both selected Hosts.
// The source Host follows that Release's acknowledged runtime.
type ServiceMoveInput struct {
	DestinationHostID string   `json:"destination_host_id"`
	EdgeHostID        string   `json:"edge_host_id"`
	SourceReleaseID   string   `json:"source_release_id"`
	After             []string `json:"after,omitempty"`
}

type acceptedServiceMove struct {
	ServiceMoveInput
	DesiredRevision int64 `json:"desired_revision"`
}

type moveReleaseCapture struct {
	source        etcd.DirectReleaseMoveSource
	render        keyvalue.Versioned[releaserender.ReleaseRenderInput]
	configuration runtimeconfiguration.Reference
	guards        []keyvalue.Condition
}

// ConfigureMoveIngress supplies the managed edge observation and reservation owner.
func (service *Service) ConfigureMoveIngress(ingress *publicingress.Service) error {
	if service == nil || service.remotePlacement == nil || ingress == nil {
		return remotePlacementUnavailable()
	}
	service.remotePlacement.moveIngress = ingress
	return nil
}

func (service *Service) MoveService(ctx context.Context, serviceID string, request ServiceMoveInput,
	idempotencyKey string,
) (idempotency.IdempotencyResponse, error) {
	return service.moveService(ctx, serviceID, request, idempotencyKey, 0)
}

func (service *Service) MoveServiceReviewed(
	ctx context.Context, serviceID string, request ServiceMoveInput, idempotencyKey string, desiredRevision int64,
) (idempotency.IdempotencyResponse, error) {
	if desiredRevision <= 0 {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed,
			"reviewed Service revision is invalid",
		)
	}
	return service.moveService(ctx, serviceID, request, idempotencyKey, desiredRevision)
}

func (service *Service) moveService(
	ctx context.Context, serviceID string, request ServiceMoveInput, idempotencyKey string, expected int64,
) (idempotency.IdempotencyResponse, error) {
	if err := request.validate(); err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	current, err := service.services.GetService(ctx, serviceID)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	fields := []requestidempotency.Field{
		requestidempotency.Field{
			Name:  "destination_host_id",
			Value: requestidempotency.String(request.DestinationHostID),
		},
		requestidempotency.Field{
			Name:  "edge_host_id",
			Value: requestidempotency.String(request.EdgeHostID),
		},
		requestidempotency.Field{
			Name:  "source_release_id",
			Value: requestidempotency.String(request.SourceReleaseID),
		},
		requestidempotency.Field{Name: "after", Value: releaseAfterValue(request.After)},
	}
	if expected > 0 {
		fields = append(fields, requestidempotency.Field{
			Name: "approved_service_revision", Value: requestidempotency.Integer(expected),
		})
	}
	body := requestidempotency.JSONBody(requestidempotency.Object(fields...))
	locator, protected, durable, replay, err := service.begin(
		ctx,
		current.Record.EnvironmentID,
		http.MethodPost,
		serviceMoveRoute,
		serviceID,
		idempotencyKey,
		body,
	)
	if err != nil || replay != nil {
		if replay != nil {
			return *replay, nil
		}
		return idempotency.IdempotencyResponse{}, err
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	if expected > 0 && current.Revision != expected {
		return idempotency.IdempotencyResponse{}, errs.New(errs.KindStateConflict, "reviewed Service changed")
	}
	if service.remotePlacement == nil || service.remotePlacement.moveIngress == nil {
		return idempotency.IdempotencyResponse{}, remotePlacementUnavailable()
	}
	input := acceptedServiceMove{ServiceMoveInput: request, DesiredRevision: current.Revision}
	return acceptReleaseRequest(
		ctx,
		service,
		current.Record.EnvironmentID,
		serviceID,
		current.Record.Desired.Name,
		workexecution.ActionMove,
		"service-move",
		request.After,
		input,
		locator,
		durable,
		protected,
		servicerecord.ServiceDesiredCondition(current),
	)
}

func (request ServiceMoveInput) validate() error {
	if ids.Validate(ids.KindHost, request.DestinationHostID) != nil ||
		ids.Validate(ids.KindHost, request.EdgeHostID) != nil ||
		request.DestinationHostID == request.EdgeHostID ||
		ids.Validate(ids.KindDeployment, request.SourceReleaseID) != nil {
		return errs.New(
			errs.KindValidationFailed,
			"Move requires distinct destination and edge Hosts and the serving Release ID",
		)
	}
	return nil
}

func (service *Service) prepareAcceptedServiceMove(
	ctx context.Context,
	accepted workqueue.TaskSnapshot,
	revision int64,
	_ time.Time,
	request acceptedServiceMove,
) (taskdependencies.Prepared, error) {
	ctx = imagefence.WithScope(ctx)
	task := accepted.Task
	remote := service.remotePlacement
	if remote == nil || remote.moveIngress == nil || task.Scope.TenantID == "" {
		return taskdependencies.Prepared{}, remotePlacementUnavailable()
	}
	if err := request.validate(); err != nil {
		return taskdependencies.Prepared{}, err
	}
	scope, err := service.ledger.LoadPlanningScopeAtRevision(
		ctx,
		task.Scope.EnvironmentID,
		revision,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, []string{task.TargetID})
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if request.DesiredRevision <= 0 || planning[0].Service.Revision != request.DesiredRevision ||
		planning[0].Projection.ServingReleaseID != request.SourceReleaseID {
		return taskdependencies.Prepared{}, moveIncumbentChanged()
	}
	incumbent, err := service.readMoveIncumbent(ctx, scope, planning[0], request.EdgeHostID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if incumbent.sourceHostID == request.DestinationHostID {
		return taskdependencies.Prepared{}, moveIncumbentChanged()
	}
	edge := incumbent.edge
	process, err := remote.moveIngress.ObserveMoveIncumbent(
		ctx,
		edge,
		task.Scope.EnvironmentID,
		incumbent.release.ID,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	reservation := ingressrecords.MoveReservation{
		TaskID: task.ID, EnvironmentID: task.Scope.EnvironmentID, ServiceID: task.TargetID,
		SourceHostID: incumbent.sourceHostID, DestinationHostID: request.DestinationHostID,
		SourceReleaseID: incumbent.release.ID, Source: ingressexecution.Receipt(*edge.Active),
		Manifest: *edge.PrivateEdge, Process: process,
	}
	if !reservation.MatchesSource(edge) {
		return taskdependencies.Prepared{}, moveIncumbentChanged()
	}
	move := &moveReleaseCapture{
		source: etcd.DirectReleaseMoveSource{EdgeHostID: edge.HostID, Reservation: reservation},
		render: incumbent.render, configuration: incumbent.configuration, guards: incumbent.conditions,
	}
	candidate := releaseCandidateInput{
		planning: planning[0], selection: workloadseal.Selection{
			Requested: &workloadseal.Requested{Reference: incumbent.image, Replicas: 1},
		},
		tag: incumbent.release.Tag, workload: incumbent.release.CandidateWorkload, move: move,
		strategy: domain.StrategyRecreate, onFailure: domain.OnFailureSwitchBack,
	}
	prepared, err := service.prepareRemoteServiceWork(
		ctx,
		scope,
		candidate,
		task,
		request.DestinationHostID,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	environment, err := workqueue.PrepareAcceptedTaskReservation(accepted, prepared.Task,
		workexecution.Claim{ScopeID: task.Scope.EnvironmentID})
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Authority.Mutations)
		return taskdependencies.Prepared{}, err
	}
	ingress, err := remote.moveIngress.PrepareReserveMove(
		ctx,
		edge.HostID,
		edge.Revision,
		reservation,
		move.guards,
	)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Authority.Mutations)
		keyvalue.ClearMutationValues(environment.Mutations)
		return taskdependencies.Prepared{}, err
	}
	authority, err := workqueue.JoinChanges(prepared.Authority, environment, ingress)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Authority.Mutations)
		keyvalue.ClearMutationValues(environment.Mutations)
		keyvalue.ClearMutationValues(ingress.Mutations)
		return taskdependencies.Prepared{}, err
	}
	prepared.Authority = authority
	return prepared, nil
}

func moveIncumbentChanged() error {
	return errs.New(
		errs.KindStateConflict,
		"Move requires the reviewed serving Release and its unchanged isolated runtime",
	)
}
