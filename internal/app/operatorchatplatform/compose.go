package operatorchatplatform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/docs"
	"github.com/AlanD20/groundplane/internal/cli"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/blueprint"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/hierarchy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatauth"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatblueprint"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatlogs"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatmaintenance"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatsecret"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatworkloads"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/controller/servicelogs"
	"github.com/AlanD20/groundplane/internal/controller/softwareactivation"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/operatorchatstore"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/operatorchatknowledge"
	"github.com/AlanD20/groundplane/internal/infra/operatorchatprovider"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type historyStore interface {
	operatorchathistory.Store
	operatorchathistory.TaskCandidateStore
}

type taskReader interface {
	operatorchatworkloads.TaskReader
	ReadNativeTasks(context.Context, []string) ([]workexecution.Task, error)
}

type Dependencies struct {
	Origin       string
	Console      *consolerelease.Store
	Store        keyvalue.Store
	History      historyStore
	Host         handlers.HostReader
	Remote       handlers.RemoteHostOperator
	Disk         RemoteDisk
	Commands     operatorchat.RestrictedHostExecutor
	Key          *ageinfra.ControllerKey
	Logger       *slog.Logger
	Hierarchy    *hierarchy.Service
	Environments *environment.Reader
	Services     operatorchatworkloads.ServiceReader
	Observations operatorchatworkloads.ServiceObserver
	Logs         *servicelogs.Service
	Tasks        taskReader
	ReleaseReads operatorchatworkloads.ReleaseReader
	Releases     *releaseoperation.Service
	MoveReview   operatorchatmaintenance.MoveContext
	Blueprints   *blueprint.Service
	Preparations operatorchatmaintenance.PreparationReader
	Activation   *softwareactivation.Service
}

type RemoteDisk interface {
	OperatorChatRootDisk(context.Context, string, uint64) (string, error)
}

func New(dependencies Dependencies) (handlers.OperatorChatOptions, *operatorchatknowledge.Reference, error) {
	origin := dependencies.Origin
	if origin == "" {
		return handlers.OperatorChatOptions{}, nil, nil
	}
	if dependencies.History == nil || dependencies.Tasks == nil {
		return handlers.OperatorChatOptions{}, nil, errs.New(
			errs.KindInternal,
			"AI Chat requires local history and native Task storage",
		)
	}
	store := operatorchatstore.New(dependencies.Store)
	diagnostics := chatHostDiagnostics{
		local: dependencies.Host, remote: dependencies.Remote, runner: runner.New(dependencies.Logger),
		disk: dependencies.Disk,
	}
	// Controller-only installs have no Agent placement record. Bind their
	// volatile chat grants to this serving Controller instance.
	controllerCommandID := ids.New(ids.KindHost)
	inventory := func(ctx context.Context) ([]operatorchat.Host, error) {
		hosts, err := operatorChatHosts(ctx, dependencies.Store)
		if err == nil && len(hosts) > 0 {
			hosts[0].CommandID = controllerCommandID
		}
		return hosts, err
	}
	auth, err := operatorchatauth.New(origin, store, inventory)
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, err
	}
	provenance := version.Provenance()
	reference, err := operatorchatknowledge.New(docs.OperatorReference(), version.Value, func() bool {
		if dependencies.Console == nil || !provenance.Known() || provenance.Validate() != nil {
			return false
		}
		_, commit, ok := dependencies.Console.CurrentSource()
		return ok && commit == provenance.Commit
	})
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, err
	}
	reference.AddCLI(cli.OperatorReference())
	connections := operatorchat.NewConnections(store, secretvalue.NewControllerKeyCipher(dependencies.Key))
	protector, err := secretvalue.NewControllerKeyProtector(dependencies.Key)
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, err
	}
	secrets, err := operatorchatsecret.New(dependencies.Store, protector)
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, err
	}
	model := operatorchatprovider.NewClient(nil)
	resources := operatorchatworkloads.ResourceScope{
		Hierarchy: dependencies.Hierarchy, Environments: dependencies.Environments, Services: dependencies.Services,
	}
	tools := append(operatorchat.BuiltinTools(reference, diagnostics), operatorchatworkloads.Tools(
		dependencies.Hierarchy,
		dependencies.Environments,
		dependencies.Services,
		dependencies.Observations,
		dependencies.ReleaseReads,
	)...)
	tools = append(tools, operatorchat.SecretFormatTools(secrets)...)
	if dependencies.Commands != nil {
		tools = append(tools, operatorchat.RestrictedHostCommandTool(dependencies.Commands))
	}
	if dependencies.Logs != nil {
		tools = append(tools, resources.Service(operatorchatlogs.Tool(dependencies.Logs)))
	}
	tools = append(tools, operatorchatworkloads.TaskTool(dependencies.Tasks))
	tools = append(
		tools,
		resources.Service(operatorchatworkloads.DeployTool(dependencies.Releases)),
		resources.Service(operatorchatworkloads.RollbackTool(dependencies.Releases)),
	)
	if dependencies.MoveReview != nil {
		tools = append(
			tools,
			resources.Service(
				operatorchatmaintenance.MoveTool(dependencies.Services, dependencies.MoveReview, dependencies.Releases),
			),
		)
	}
	if dependencies.Blueprints != nil {
		tools = append(tools, operatorchatblueprint.Tools(dependencies.Blueprints)...)
	}
	tools = append(tools, operatorchatmaintenance.SoftwareTools(dependencies.Preparations, dependencies.Activation)...)
	chat := operatorchat.New(auth, connections, model, reference, tools)
	chat.AttachHistory(dependencies.History)
	chat.AttachTaskCandidates(dependencies.History, dependencies.Tasks.ReadNativeTasks)
	chat.SetAuditLogger(dependencies.Logger)
	return handlers.OperatorChatOptions{
		Auth: auth, Chat: chat, Connections: connections,
		Links: operatorchat.NewSubscriptionLinks(auth, connections, auth.Origin()),
	}, reference, nil
}

func operatorChatHosts(
	ctx context.Context, store keyvalue.Store,
) ([]operatorchat.Host, error) {
	local, err := hostbindings.ReadLocalIdentity(ctx, store, 0)
	if err != nil {
		return nil, err
	}
	controller := operatorchat.Host{
		OperatorChatHost: api.OperatorChatHost{
			ID:   operatorchat.LocalControllerID,
			Name: "Controller",
			Kind: operatorchat.Control,
		},
		PlacementID: local.Record,
	}
	if local.Revision != 0 {
		binding, err := hostbindings.ReadLocal(ctx, store, local.ReadRevision)
		if err == nil {
			controller.ColocatedAgent = true
			controller.ColocatedAgentID = binding.Binding.AgentID
		} else if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
			return nil, err
		}
	}
	hosts := []operatorchat.Host{controller}
	remote := remotehosts.NewRepository(store)
	cursor := ""
	for range 16 {
		page, err := remote.ListHosts(ctx, keyvalue.PageRequest{Limit: 128, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			host := item.Record
			if host.Agent != nil && time.Now().Before(host.Agent.Certificate.ExpiresAt) {
				hosts = append(hosts, operatorchat.Host{
					OperatorChatHost: api.OperatorChatHost{ID: host.ID, Name: host.Name, Kind: "agent"},
					Generation:       host.Generation,
				})
			}
		}
		if page.NextCursor == "" {
			return hosts, nil
		}
		if page.NextCursor == cursor || len(hosts) > 1024 {
			return nil, errs.New(errs.KindRequestUnavailable, "chat host catalog exceeded its supported bounds")
		}
		cursor = page.NextCursor
	}
	return nil, errs.New(errs.KindRequestUnavailable, "chat host catalog exceeded its supported bounds")
}

type chatHostDiagnostics struct {
	local  handlers.HostReader
	remote handlers.RemoteHostOperator
	runner runner.Runner
	disk   RemoteDisk
}

func (diagnostics chatHostDiagnostics) Status(ctx context.Context, host operatorchat.Host) (string, error) {
	if host.Kind == operatorchat.Control {
		view, err := diagnostics.local.Show(ctx)
		if err != nil {
			return "", err
		}
		return operatorchat.HostStatusText(view), nil
	}
	if diagnostics.remote == nil {
		return "", errs.New(errs.KindRequestUnavailable, "remote Agent host is unavailable")
	}
	view, err := diagnostics.remote.ShowRemoteHost(ctx, host.ID)
	if err != nil {
		return "", err
	}
	if view.Generation != host.Generation || view.State != "enrolled" {
		return "", errs.New(errs.KindStateConflict, "remote Agent enrollment changed")
	}
	return fmt.Sprintf("Agent: %s\nEnrollment: %s\nConnected: %t\nGeneration: %d",
		view.AgentID, view.State, view.Connected, view.Generation), nil
}

func (diagnostics chatHostDiagnostics) RootDisk(ctx context.Context, host operatorchat.Host) (string, error) {
	if host.Kind != operatorchat.Control {
		if diagnostics.disk == nil {
			return "", errs.New(errs.KindRequestUnavailable, "remote Linux command transport is unavailable")
		}
		return diagnostics.disk.OperatorChatRootDisk(ctx, host.ID, host.Generation)
	}
	result, err := diagnostics.runner.Run(ctx, runner.RunCmdOpts{
		Name: "/usr/bin/setpriv",
		Args: []string{
			"--reuid=65534", "--regid=65534", "--clear-groups", "--no-new-privs",
			"--", "/usr/bin/df", "-h", "--", "/",
		},
		Dir: "/", Env: []string{"LANG=C", "LC_ALL=C", "PATH=/usr/bin"}, ReplaceEnv: true,
		Timeout: 5 * time.Second, CaptureLimitBytes: 4_096,
	})
	if err != nil {
		return "", errors.Join(errs.New(errs.KindRequestFailed, "disk diagnostic failed"), err)
	}
	return fmt.Sprintf("Exit status %d\n%s", result.ExitCode, result.Stdout), nil
}
