package serviceread

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/api"
)

type MoveReviewSource interface {
	ReviewMoveSource(
		context.Context,
		keyvalue.Versioned[servicerecord.ServiceRecord],
		string,
	) (sourceHostID, sourceReleaseID string, err error)
}

// ConfigureMoveReview enables optional move review through the managed edge.
// Call during composition, before the Reader serves requests.
func (reader *Reader) ConfigureMoveReview(edgeHostID string, source MoveReviewSource) {
	reader.moveEdgeHostID = edgeHostID
	reader.moveReview = source
}

func (reader *Reader) ReviewServiceMove(
	ctx context.Context,
	current keyvalue.Versioned[servicerecord.ServiceRecord],
) (*api.ServiceMoveContext, error) {
	edgeHostID := reader.moveEdgeHostID
	if reader.moveReview == nil || ids.Validate(ids.KindHost, edgeHostID) != nil {
		return nil, nil
	}
	sourceHostID, sourceReleaseID, err := reader.moveReview.ReviewMoveSource(
		ctx,
		current,
		edgeHostID,
	)
	if err != nil || sourceHostID == edgeHostID ||
		ids.Validate(ids.KindHost, sourceHostID) != nil ||
		ids.Validate(ids.KindDeployment, sourceReleaseID) != nil {
		// Move review is optional. An ineligible source or an unavailable
		// live probe leaves the regular Service detail available.
		return nil, nil
	}
	return &api.ServiceMoveContext{
		SourceHostID: sourceHostID, SourceReleaseID: sourceReleaseID, EdgeHostID: edgeHostID,
	}, nil
}
