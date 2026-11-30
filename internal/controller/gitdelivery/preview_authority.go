package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type previewRunView struct {
	view      runView
	source    PreviewSource
	condition keyvalue.Condition
}

type PreviewSnapshot struct {
	Run        Run
	Source     PreviewSource
	Conditions []keyvalue.Condition
}

func (service *Service) PreviewCurrent(ctx context.Context, owner PreviewOwner) (PreviewSnapshot, error) {
	return service.PreviewCurrentAt(ctx, owner, 0)
}

func (service *Service) PreviewCurrentAt(ctx context.Context, owner PreviewOwner, at int64) (PreviewSnapshot, error) {
	if !owner.valid() || at < 0 {
		return PreviewSnapshot{}, previewDenied()
	}
	serviceID := owner.Target.ServiceID
	read, err := service.repository.store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{previewOwnerKey(serviceID), headKey(serviceID)}, Revision: at,
	})
	if err != nil {
		return PreviewSnapshot{}, err
	}
	if read == nil || read.ReadRevision <= 0 || (at > 0 && read.ReadRevision != at) || len(read.Values) != 2 {
		return PreviewSnapshot{}, previewDenied()
	}
	defer keyvalue.ClearValues(read.Values)
	ownerRow, head := read.Values[0], read.Values[1]
	guards := []keyvalue.Condition{
		condition(previewOwnerKey(serviceID), revision(ownerRow)),
		condition(headKey(serviceID), revision(head)),
	}
	if ownerRow == nil {
		if head != nil {
			return PreviewSnapshot{}, previewDenied()
		}
		return PreviewSnapshot{Conditions: guards}, nil
	}
	storedOwner, err := recordcodec.Decode[PreviewOwner](ownerRow.Value, previewOwnerKind)
	if err != nil || storedOwner != owner || ownerRow.Key != guards[0].Key ||
		ownerRow.ModRevision <= 0 || ownerRow.ModRevision > read.ReadRevision {
		return PreviewSnapshot{}, previewDenied()
	}
	if head == nil {
		return PreviewSnapshot{Conditions: guards}, nil
	}
	id := string(head.Value)
	if head.Key != guards[1].Key || head.ModRevision <= 0 || head.ModRevision > read.ReadRevision ||
		ids.Validate(ids.KindOperation, id) != nil {
		return PreviewSnapshot{}, previewDenied()
	}
	current, err := service.previewRun(ctx, id, read.ReadRevision)
	if err != nil {
		return PreviewSnapshot{}, err
	}
	if current.source.Owner != owner || !current.view.isLatest || current.view.head != head.ModRevision {
		return PreviewSnapshot{}, previewDenied()
	}
	return PreviewSnapshot{Run: current.view.run, Source: current.source,
		Conditions: append(guards, current.condition, condition(runKey(id), current.view.rev))}, nil
}

func (service *Service) previewRun(ctx context.Context, id string, at int64) (previewRunView, error) {
	view, err := service.repository.runAt(ctx, id, at)
	if err != nil {
		return previewRunView{}, err
	}
	source, guard, _, err := service.repository.readPreviewRun(ctx, view.run, at)
	if err != nil {
		return previewRunView{}, err
	}
	if guard.ModRevision <= 0 {
		return previewRunView{}, previewDenied()
	}
	return previewRunView{view: view, source: source, condition: guard}, nil
}

// Forward effects for previews are different from read-only recovery. Once
// the captured PR head, policy or generation is invalidated, no subsequent
// Git dispatch, registry scope or native activation can use it.
func (service *Service) previewForward(ctx context.Context, run Run, at int64) ([]keyvalue.Condition, error) {
	source, guard, revision, err := service.repository.readPreviewRun(ctx, run, at)
	if err != nil || guard.ModRevision == 0 {
		return nil, err
	}
	points := []keyvalue.Condition{guard}
	prefixes := make([]keyvalue.Condition, 0, 1)
	for _, condition := range source.Conditions {
		if condition.Prefix {
			if !slices.Contains(prefixes, condition) {
				prefixes = append(prefixes, condition)
			}
		} else {
			points = append(points, condition)
		}
	}
	checked, err := service.repository.confirmAuthorityGuards(ctx, points, revision, previewDenied())
	if err != nil {
		return nil, err
	}
	for _, condition := range prefixes {
		read, err := service.repository.store.Range(ctx, keyvalue.RangeRequest{
			Prefix: condition.Key, Limit: 1, Revision: revision,
		})
		if err != nil {
			return nil, err
		}
		if read == nil {
			return nil, previewDenied()
		}
		empty := read.ReadRevision == revision && !read.More && len(read.Values) == 0
		keyvalue.ClearRangeValues(read.Values)
		if !empty {
			return nil, previewDenied()
		}
	}
	return append(checked, prefixes...), nil
}

func (repository *Repository) readPreviewRun(ctx context.Context, run Run, at int64,
) (PreviewSource, keyvalue.Condition, int64, error) {
	key := previewRunKey(run.ID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return PreviewSource{}, keyvalue.Condition{}, 0, err
	}
	if read == nil || read.ReadRevision <= 0 || (at > 0 && read.ReadRevision != at) || len(read.Values) != 1 {
		return PreviewSource{}, keyvalue.Condition{}, 0, previewDenied()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	guard := condition(key, revision(row))
	if row == nil {
		return PreviewSource{}, guard, read.ReadRevision, nil
	}
	source, err := recordcodec.Decode[PreviewSource](row.Value, previewRunKind)
	if err != nil || !source.valid() || source.Owner.Target != run.Binding.Target || source.Commit != run.Commit ||
		row.Key != key || row.ModRevision <= 0 || row.ModRevision > read.ReadRevision {
		return PreviewSource{}, keyvalue.Condition{}, 0, previewDenied()
	}
	return source, guard, read.ReadRevision, nil
}

func (service *Service) PreviewGeneration(ctx context.Context, id string, generation uint64) (
	PreviewOwner, keyvalue.Condition, error,
) {
	if !previewIdentity.MatchString(id) || generation == 0 {
		return PreviewOwner{}, keyvalue.Condition{}, previewDenied()
	}
	key := previewGenerationKey(id, generation)
	result, err := service.repository.store.Get(ctx, key)
	if err != nil {
		return PreviewOwner{}, keyvalue.Condition{}, err
	}
	if result == nil || result.ReadRevision <= 0 {
		return PreviewOwner{}, keyvalue.Condition{}, previewDenied()
	}
	row := result.Entry
	guard := condition(key, revision(row))
	if row == nil {
		return PreviewOwner{}, guard, nil
	}
	defer clear(row.Value)
	owner, err := recordcodec.Decode[PreviewOwner](row.Value, previewOwnerKind)
	if err != nil || !owner.valid() || owner.PreviewID != id || owner.Generation != generation || row.Key != key ||
		row.ModRevision <= 0 || row.ModRevision > result.ReadRevision {
		return PreviewOwner{}, keyvalue.Condition{}, previewDenied()
	}
	return owner, guard, nil
}
