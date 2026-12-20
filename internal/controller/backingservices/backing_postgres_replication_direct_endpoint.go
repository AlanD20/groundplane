package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DirectPostgresReplicationEndpointReviewer uses the existing protected
// PostgreSQL catalog lane to read the ordinary Direct serving endpoint before
// the replication stage attaches an additional private network.
type DirectPostgresReplicationEndpointReviewer struct {
	backings   *backingrecords.Repository
	planner    *backupplanning.Planner
	placement  *hostplacement.Resolver
	channel    managedPostgresAdoptionChannel
	volumeRoot string
}

func NewDirectPostgresReplicationEndpointReviewer(backings *backingrecords.Repository, planner *backupplanning.Planner,
	placement *hostplacement.Resolver, channel managedPostgresAdoptionChannel, volumeRoot string,
) (*DirectPostgresReplicationEndpointReviewer, error) {
	if backings == nil || planner == nil || placement == nil || channel == nil ||
		environmentpath.ValidateRoot(volumeRoot) != nil {
		return nil, errs.New(errs.KindInternal, "Direct PostgreSQL replication endpoint review is not configured")
	}
	return &DirectPostgresReplicationEndpointReviewer{backings: backings, planner: planner, placement: placement,
		channel: channel, volumeRoot: volumeRoot}, nil
}

// Prepare reads the current source, exact registered Agent process, and
// applied/runtime intent rows at the approved revision. The returned fragment
// is joined to one publication of the native ChangeRuntime Work.
func (reviewer *DirectPostgresReplicationEndpointReviewer) Prepare(ctx context.Context,
	source backingrecords.PostgresReplicationWriterFenceSource, item workexecution.Item,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if reviewer == nil || keyvalue.ValidateContext(ctx) != nil {
		return zero, errs.New(errs.KindStateConflict, "Direct PostgreSQL replication endpoint review is unavailable")
	}
	captured, err := reviewer.backings.ReadDirectPostgresReplicationEndpointCapture(ctx, source, reviewer.volumeRoot)
	if err != nil {
		return zero, err
	}
	query, guards, err := reviewer.planner.ReadPostgresManagedAdoptionAuthority(
		ctx,
		captured.Owner,
		captured.Target,
		captured.Subnet,
	)
	if err != nil {
		return zero, err
	}
	request, err := executionplan.EncodePostgresRecoveryCatalogRequest(query, reviewer.volumeRoot)
	if err != nil {
		return zero, err
	}
	selected, err := reviewer.placement.Resolve(ctx, source.HostID, source.Revision, workexecution.BackingChange)
	if err != nil {
		return zero, err
	}
	if selected.Identity.HostID != source.HostID {
		return zero, errs.New(errs.KindStateConflict, "Direct PostgreSQL replication endpoint belongs to another Host")
	}
	sentAt := time.Now().UTC()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	proof, err := reviewer.channel.ObserveManagedPostgresAdoption(
		ctx,
		selected.Identity,
		selected.ProcessGeneration,
		reviewer.volumeRoot,
		request,
	)
	if err != nil {
		return zero, err
	}
	receivedAt := time.Now().UTC()
	if proof.Actor != selected.Identity || proof.Validate(captured.Target, captured.Subnet) != nil ||
		proof.Storage != source.Original.Storage {
		return zero, errs.New(
			errs.KindStateConflict,
			"Direct PostgreSQL Agent returned a different reviewed serving generation",
		)
	}
	guards, err = keyvalue.MergeExactGuards(guards, selected.Conditions)
	if err != nil {
		return zero, err
	}
	return reviewer.backings.PrepareDirectPostgresReplicationEndpointPublication(ctx, source, item, captured.Target,
		proof, guards, reviewer.volumeRoot, sentAt, receivedAt)
}
