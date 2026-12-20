package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	dockerreference "github.com/distribution/reference"
)

type ResolvePostgresRestoreCandidateImage func(context.Context, string, int64, string, string) (
	composerender.BackingRuntimeImage, string, []keyvalue.Condition, error,
)

// NewPostgresRestoreCandidateImageResolver pins a proposed fetched image to
// the owning Agent process and the image catalog revision before review.
func NewPostgresRestoreCandidateImageResolver(placements *hostplacement.Resolver,
	resolve ResolveBackingRestoreImage, images workloadseal.Resolver,
) (ResolvePostgresRestoreCandidateImage, error) {
	if placements == nil || resolve == nil || images == nil {
		return nil, errs.New(errs.KindInternal, "PostgreSQL replacement image resolution is unavailable")
	}
	return func(ctx context.Context, hostID string, revision int64, reference, serviceID string) (
		composerender.BackingRuntimeImage, string, []keyvalue.Condition, error,
	) {
		var zero composerender.BackingRuntimeImage
		selected, err := placements.Resolve(ctx, hostID, revision, workexecution.BackingChange)
		if err != nil {
			return zero, "", nil, err
		}
		ctx = imagefence.WithScope(ctx)
		image, localID, err := captureFetchedPostgresImage(ctx, reference, serviceID, selected, resolve, images)
		if err != nil {
			return zero, "", nil, err
		}
		imageRevision, captured := imagefence.Revision(ctx)
		if !captured || imageRevision > revision {
			return zero, "", nil, errs.New(
				errs.KindStateConflict,
				"The selected PostgreSQL image changed during restore review",
			)
		}
		return image, localID, append(
			selected.Conditions,
			keyvalue.Condition{Key: imagefence.Key, ModRevision: imageRevision},
		), nil
	}, nil
}

func matchesPostgresRestoreReplacementImage(image composerender.BackingRuntimeImage, reference string) bool {
	requested, err := dockerreference.ParseNormalizedNamed(reference)
	if err != nil {
		return false
	}
	return requested.String() == image.SelectedReference()
}
