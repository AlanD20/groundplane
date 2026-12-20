package backup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/imagedelivery"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func NewCompiledMySQLInstanceToolSelector(
	store keyvalue.Store, images workloadseal.Resolver,
) (MySQLInstanceToolSelector, error) {
	resolve, err := newCompiledMySQLToolSelector(store, images, workexecution.Backup)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, input backupplanning.BackupInstanceSourceInput) (MySQLInstanceTool, error) {
		if input.Adapter != "mysql" || input.ReadRevision <= 0 {
			return MySQLInstanceTool{}, errs.New(
				errs.KindValidationFailed,
				"MySQL Shell selection requires a captured MySQL runtime",
			)
		}
		selected, err := resolve(ctx, input.ReadRevision)
		if err != nil {
			return MySQLInstanceTool{}, err
		}
		return MySQLInstanceTool{
			ImageReference:  selected.Pin.Image.RepositoryDigest,
			LocalImageID:    selected.Pin.LocalImageID,
			PlacementGuards: selected.Conditions,
		}, nil
	}, nil
}

func newCompiledMySQLToolSelector(
	store keyvalue.Store, images workloadseal.Resolver, required workexecution.Operation,
) (MySQLInstanceRestoreToolSelector, error) {
	placement, err := hostplacement.New(store)
	if err != nil {
		return nil, err
	}
	if images == nil {
		return nil, errs.New(errs.KindInternal, "MySQL Shell selection requires the authenticated Agent image resolver")
	}
	fencedImages := imagedelivery.SelectionResolver{Images: images, Store: store}
	return func(ctx context.Context, revision int64) (MySQLShellSelection, error) {
		if ctx == nil || revision <= 0 {
			return MySQLShellSelection{}, errs.New(
				errs.KindValidationFailed,
				"MySQL Shell selection requires an exact planning revision",
			)
		}
		catalog, err := mysql84protocol.CompiledRelease()
		if err != nil {
			return MySQLShellSelection{}, err
		}
		host, err := hostbindings.ReadLocal(ctx, store, revision)
		if err != nil {
			return MySQLShellSelection{}, err
		}
		assigned, err := placement.Resolve(ctx, host.Binding.HostID, revision, required)
		if err != nil {
			return MySQLShellSelection{}, err
		}
		ctx = imagefence.WithScope(ctx)
		tool, err := resolveMySQLReleaseTool(ctx, catalog, assigned, host, fencedImages)
		if err != nil {
			return MySQLShellSelection{}, err
		}
		imageRevision, captured := imagefence.Revision(ctx)
		if !captured {
			return MySQLShellSelection{}, errs.New(errs.KindInternal, "MySQL Shell image comparison was not captured")
		}
		tool.Conditions = append(tool.Conditions, keyvalue.Condition{Key: imagefence.Key, ModRevision: imageRevision})
		return tool, nil
	}, nil
}

func resolveMySQLReleaseTool(ctx context.Context, catalog mysql84protocol.ReleaseIndex,
	assigned hostplacement.Snapshot, host hostbindings.Snapshot, images workloadseal.Resolver,
) (MySQLShellSelection, error) {
	if assigned.Identity.AgentID != host.Binding.AgentID || assigned.Identity.HostID != host.Binding.HostID ||
		assigned.Platform.HostID != host.Binding.HostID ||
		assigned.ReadRevision != host.ReadRevision || assigned.Platform.Validate() != nil {
		return MySQLShellSelection{}, errs.New(
			errs.KindAgentReadinessChanged,
			"MySQL Shell selection host authority changed",
		)
	}
	selected, err := catalog.Select(assigned.Platform.Architecture)
	if err != nil {
		return MySQLShellSelection{}, err
	}
	seals, err := workloadseal.ResolveForProcess(
		ctx,
		images,
		assigned.Identity.AgentID,
		assigned.ProcessGeneration,
		[]workloadseal.Selection{
			{Requested: &workloadseal.Requested{Reference: selected.RepositoryDigest, Replicas: 1}},
		},
	)
	if err != nil {
		return MySQLShellSelection{}, err
	}
	if len(seals) != 1 {
		return MySQLShellSelection{}, errs.New(
			errs.KindStateConflict,
			"Agent MySQL Shell image resolution is incomplete",
		)
	}
	pin := mysql84protocol.RestoreToolPin{
		HostID:       host.Binding.HostID,
		Image:        selected,
		LocalImageID: seals[0].LocalImageID,
	}
	if err := pin.Validate(); err != nil {
		return MySQLShellSelection{}, errs.New(
			errs.KindStateConflict,
			"Agent MySQL Shell image differs from the authenticated native release",
		)
	}
	guards, err := keyvalue.MergeExactGuards(host.Conditions, assigned.Conditions)
	if err != nil {
		return MySQLShellSelection{}, err
	}
	return MySQLShellSelection{Pin: pin, Conditions: guards}, nil
}
