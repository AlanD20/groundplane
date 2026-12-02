package remotehost

import (
	"context"
	"net/http"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/ids"
	record "github.com/AlanD20/groundplane/internal/common/remotehost"
	intent "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const OperatorRoute = "/remote-hosts"
const HostRoute = OperatorRoute + "/{id}"
const EnrollmentRoute = HostRoute + "/enrollment"

type OperatorRepository interface {
	ListHosts(context.Context, keyvalue.PageRequest) (keyvalue.Page[record.Host], error)
	PublishOperatorChange(context.Context, record.VersionedHost, record.Host, workqueue.Change) (bool, error)
	PublishOperatorRemoval(context.Context, string, record.VersionedHost, workqueue.Change) (bool, error)
}

// Operator manages public CSR approval through the trusted human boundary.
// The Agent must confirm possession on its separate authenticated transport.
type Operator struct {
	service      *Service
	repository   OperatorRepository
	intents      *intent.Coordinator
	replays      *etcd.IdempotencyRepository
	registration *operatorRegistration
	connected    func(HostView) bool
}

func NewOperator(service *Service, repository OperatorRepository, intents *intent.Coordinator,
	replays *etcd.IdempotencyRepository,
) (*Operator, error) {
	if service == nil || repository == nil || intents == nil || replays == nil {
		return nil, errs.New(errs.KindInternal, "Remote Host operator dependencies are unavailable")
	}
	return &Operator{service: service, repository: repository, intents: intents, replays: replays}, nil
}

func (operator *Operator) ListRemoteHosts(
	ctx context.Context,
	request keyvalue.PageRequest,
) (api.Page[api.RemoteHost], error) {
	page, err := operator.repository.ListHosts(ctx, request)
	if err != nil {
		return api.Page[api.RemoteHost]{}, err
	}
	result := api.Page[api.RemoteHost]{
		Items: make([]api.RemoteHost, 0, len(page.Items)), Revision: page.Revision, NextCursor: page.NextCursor,
	}
	for _, host := range page.Items {
		view, err := operator.projectHost(ctx, hostView(host.Record))
		if err != nil {
			return api.Page[api.RemoteHost]{}, err
		}
		result.Items = append(result.Items, view)
	}
	return result, nil
}

func (operator *Operator) ShowRemoteHost(ctx context.Context, hostID string) (api.RemoteHost, error) {
	host, err := operator.service.Show(ctx, hostID)
	if err != nil {
		return api.RemoteHost{}, err
	}
	return operator.projectHost(ctx, host)
}

func (operator *Operator) CreateRemoteHost(
	ctx context.Context,
	name, key string,
) (idempotency.IdempotencyResponse, error) {
	return operator.mutate(ctx, humanMutation{
		method: http.MethodPost, route: OperatorRoute, key: key, status: http.StatusCreated,
		fields: []intent.Field{{Name: "name", Value: intent.String(name)}},
	}, func() (hostChange, error) {
		host := record.Host{ID: ids.New(ids.KindHost), Name: name}
		if err := host.Validate(); err != nil {
			return hostChange{}, err
		}
		return withHostResponse(hostChange{next: host}, publicHost(hostView(host)))
	})
}

func (operator *Operator) RevokeRemoteHostEnrollment(
	ctx context.Context,
	hostID string,
	generation uint64,
	key string,
) (
	idempotency.IdempotencyResponse, error,
) {
	return operator.mutate(ctx, humanMutation{
		method: http.MethodDelete, route: EnrollmentRoute, key: key, hostID: hostID, status: http.StatusNoContent,
		fields: []intent.Field{{Name: "expected_generation", Value: intent.String(strconv.FormatUint(generation, 10))}},
	}, func() (hostChange, error) {
		current, err := operator.service.read(ctx, hostID)
		if err != nil {
			return hostChange{}, err
		}
		next := current.Host
		if generation == 0 || generation != next.Generation {
			return hostChange{}, staleHost()
		}
		next.Agent, next.Pending = nil, nil
		return hostChange{previous: current, next: next}, nil
	})
}

func (operator *Operator) RemoveRemoteHost(
	ctx context.Context,
	hostID, key string,
) (idempotency.IdempotencyResponse, error) {
	if err := ids.Validate(ids.KindHost, hostID); err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	return operator.mutate(ctx, humanMutation{
		method: http.MethodDelete, route: HostRoute, key: key, hostID: hostID, status: http.StatusNoContent,
	}, func() (hostChange, error) {
		current, err := operator.service.read(ctx, hostID)
		if err != nil {
			kind, _ := errs.KindOf(err)
			if kind != errs.KindRequestNotFound {
				return hostChange{}, err
			}
		}
		if current.Host.Generation != 0 {
			return hostChange{}, errs.New(
				errs.KindStateConflict,
				"Only a Host that has never been enrolled can be removed",
			)
		}
		return hostChange{previous: current, removeHostID: hostID}, nil
	})
}

func publicHost(view HostView) api.RemoteHost {
	host := api.RemoteHost{
		ID:         view.ID,
		Name:       view.Name,
		State:      string(view.State),
		AgentID:    view.AgentID,
		Generation: view.Generation,
	}
	if !view.CredentialExpiry.IsZero() {
		host.CredentialExpiry = &view.CredentialExpiry
	}
	return host
}
