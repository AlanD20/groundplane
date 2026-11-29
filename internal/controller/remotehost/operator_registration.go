package remotehost

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/remoteregistration"
	intent "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const RegistrationRoute = OperatorRoute + "/{id}/registration"

type operatorRegistration struct {
	service     *RegistrationService
	origin, pin string
}

func (operator *Operator) ConfigureRegistration(service *RegistrationService, origin, pin string,
	connected func(HostView) bool,
) {
	if service != nil {
		operator.registration = &operatorRegistration{service: service, origin: origin, pin: pin}
	}
	operator.connected = connected
}

type registrationReceipt struct {
	ID string `json:"registration_id"`
}

func (operator *Operator) IssueRemoteHostRegistration(ctx context.Context, hostID string,
	input api.RemoteHostRegistrationRequest, key string,
) (api.RemoteHostRegistration, error) {
	registration := operator.registration
	if registration == nil {
		return api.RemoteHostRegistration{}, registrationUnavailable()
	}
	locator := idempotency.IdempotencyLocator{
		ScopeKind: idempotency.IdempotencyScopePlatform, ScopeID: "-",
		Method: http.MethodPost, Route: RegistrationRoute, Key: key,
	}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return api.RemoteHostRegistration{}, err
	}
	version, digest, err := intent.Canonicalize(ctx, intent.CanonicalIntentV1{
		Method: http.MethodPost, Route: RegistrationRoute, Scope: intent.Scope{Kind: intent.ScopePlatform},
		Path: []intent.PathBinding{{Name: "id", Value: hostID}}, Query: intent.Object(),
		Body: intent.JSONBody(intent.Object(intent.Field{
			Name: "expected_generation", Value: intent.String(strconv.FormatUint(input.ExpectedGeneration, 10)),
		})),
	})
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	defer digest.Destroy()
	evidence, err := operator.intents.ProtectIntent(ctx, version, digest)
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	defer evidence.Destroy()
	prior, found, err := operator.intents.ResolveExisting(ctx, operator.replays, locator, evidence)
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	var replay registrationReceipt
	if found {
		if err := json.Unmarshal(prior.Response.Body, &replay); err != nil || replay.ID == "" {
			return api.RemoteHostRegistration{}, errs.New(errs.KindInternal, "Agent registration receipt is invalid")
		}
	}
	issue, err := registration.service.Issue(ctx, hostID, input.ExpectedGeneration, key, replay.ID,
		func(ticket remoteregistration.Ticket) (workqueue.Change, error) {
			return registrationPublication(locator, evidence, ticket)
		})
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	defer clear(issue.Secret.raw[:])
	host := publicHost(issue.Host)
	host.Registration = &api.RemoteHostRegistrationStatus{ID: issue.ID, ExpiresAt: issue.ExpiresAt}
	return api.RemoteHostRegistration{
		Host: host, RegistrationID: issue.ID, ExpiresAt: issue.ExpiresAt, Secret: issue.Secret.BootstrapValue(),
		InstallCommand: "sudo groundplane remote-host install --bootstrap-url " + registrationShellArg(
			registration.origin,
		) +
			" --controller-pin " + registrationShellArg(
			registration.pin,
		) + " --host-id " + registrationShellArg(
			hostID,
		),
	}, nil
}

func registrationPublication(locator idempotency.IdempotencyLocator, evidence intent.ProtectedEvidence,
	ticket remoteregistration.Ticket,
) (workqueue.Change, error) {
	body, err := json.Marshal(registrationReceipt{ID: ticket.ID})
	if err != nil {
		return workqueue.Change{}, errs.Wrap(errs.KindInternal, err)
	}
	protected, err := evidence.DurableRecord()
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(protected.Ciphertext)
	marker, err := idempotency.NewCompletedDirectIdempotencyMarker(locator, protected,
		idempotency.IdempotencyResponse{Status: http.StatusCreated, ContentKind: "application/json", Body: body},
		ticket.IssuedAt)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	conditions, mutations, err := idempotency.PreparePublication(marker)
	return workqueue.Change{Conditions: conditions, Mutations: mutations}, err
}

func (operator *Operator) CancelRemoteHostRegistration(ctx context.Context, hostID, registrationID string) error {
	if operator.registration == nil {
		return registrationUnavailable()
	}
	return operator.registration.service.Cancel(ctx, hostID, registrationID)
}

func (operator *Operator) projectHost(ctx context.Context, view HostView) (api.RemoteHost, error) {
	host := publicHost(view)
	if operator.connected != nil && view.State == HostEnrolled {
		host.Connected = operator.connected(view)
	}
	if operator.registration != nil {
		status, err := operator.registration.service.status(ctx, view)
		if err != nil {
			return api.RemoteHost{}, err
		}
		host.Registration = status
	}
	return host, nil
}

func registrationUnavailable() error {
	return errs.New(errs.KindRequestUnavailable, "Remote Agent registration is unavailable")
}

func registrationShellArg(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}
