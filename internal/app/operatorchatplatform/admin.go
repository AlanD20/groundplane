package operatorchatplatform

import (
	"context"
	"os"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/operatorchatadmin"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatauth"
	"github.com/AlanD20/groundplane/internal/infra/docker/etcdcontainer"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/operatorchatstore"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Admin struct{ ConfigPath string }

func (admin Admin) IssueInvite(
	ctx context.Context,
	input operatorchatadmin.InviteRequest,
) (operatorchatadmin.Invite, error) {
	service, store, err := admin.open(ctx)
	if err != nil {
		return operatorchatadmin.Invite{}, err
	}
	defer store.Close()
	grantedTenants, err := resolveInvitationTenants(
		ctx,
		hierarchy.NewReader(store),
		input.TenantSlugs,
	)
	if err != nil {
		return operatorchatadmin.Invite{}, err
	}
	hosts, err := operatorChatHosts(ctx, store)
	if err != nil {
		return operatorchatadmin.Invite{}, err
	}
	grant := operatorchatauth.Grant{
		AllowResources: true,
		CanWrite:       input.AllowWrite,
		TenantIDs:      grantedTenants,
	}
	for _, host := range hosts {
		if input.AllHosts || host.Kind == operatorchat.Control && input.Controller ||
			host.IsAgentHost() && slices.Contains(input.AgentIDs, host.ID) {
			grant.HostIDs = append(grant.HostIDs, host.ID)
		}
	}
	for _, id := range input.AgentIDs {
		if !slices.ContainsFunc(
			hosts,
			func(host operatorchat.Host) bool { return host.ID == id && host.IsAgentHost() },
		) {
			return operatorchatadmin.Invite{}, errs.New(
				errs.KindRequestNotFound,
				"an Agent host is not enrolled",
			)
		}
	}
	invite, err := service.IssueInvite(ctx, input.Label, grant)
	return operatorchatadmin.Invite{
		OperatorID: invite.OperatorID, Secret: invite.Secret, ExpiresAt: invite.ExpiresAt, Origin: service.Origin(),
	}, err
}

type invitationTenantLookup interface {
	ResolveTenant(context.Context, string) (keyvalue.Versioned[hierarchy.TenantRecord], error)
}

func resolveInvitationTenants(
	ctx context.Context,
	reader invitationTenantLookup,
	slugs []string,
) ([]string, error) {
	if slugs == nil {
		return nil, nil
	}
	if len(slugs) == 0 || len(slugs) > operatorchatauth.MaxGrantedTenants {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Operator invite must name between 1 and 128 Tenants",
		)
	}
	ids := make([]string, 0, len(slugs))
	for _, slug := range slugs {
		tenant, err := reader.ResolveTenant(ctx, slug)
		if err != nil {
			return nil, err
		}
		if tenant.Record.DeletionTaskID != "" || slices.Contains(ids, tenant.Record.ID) {
			return nil, errs.New(
				errs.KindValidationFailed,
				"Operator invite has a duplicate or deleting Tenant",
			)
		}
		ids = append(ids, tenant.Record.ID)
	}
	return ids, nil
}

func (admin Admin) RevokeOperator(ctx context.Context, id string) error {
	service, store, err := admin.open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	return service.RevokeOperator(ctx, id)
}

func (admin Admin) open(ctx context.Context) (*operatorchatauth.Service, keyvalue.Store, error) {
	if os.Geteuid() != 0 {
		return nil, nil, errs.New(
			errs.KindRequestForbidden,
			"run operator chat administration as root on the Controller",
		)
	}
	cfg, _, err := config.LoadControllerDocument(ctx, admin.ConfigPath)
	if err != nil {
		return nil, nil, err
	}
	if cfg.OperatorChat.Origin == "" {
		return nil, nil, errs.New(
			errs.KindRequestUnavailable,
			"operator chat is disabled on this Controller",
		)
	}
	store, err := etcd.New(
		ctx,
		etcdcontainer.Endpoints(),
		cfg.Etcd.KeyPrefix,
		cfg.Maintenance,
		etcdcontainer.DataDirectory,
	)
	if err != nil {
		return nil, nil, err
	}
	service, err := operatorchatauth.New(
		cfg.OperatorChat.Origin,
		operatorchatstore.New(store),
		func(ctx context.Context) ([]operatorchat.Host, error) { return operatorChatHosts(ctx, store) },
	)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	return service, store, nil
}
