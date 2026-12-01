package gitdelivery

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const previewOwnerKind = "git-preview-binding-owner"
const previewRunKind = "git-preview-run-authority"
const maximumPreviewGuards = 48

var previewIdentity = regexp.MustCompile(`\A[0-9a-f]{64}\z`)

// PreviewOwner binds a native Git binding to one generated Preview Service.
type PreviewOwner struct {
	Target     Target `json:"target"`
	PreviewID  string `json:"preview_id"`
	Generation uint64 `json:"generation"`
}

func (owner PreviewOwner) valid() bool {
	return owner.Target.validate() == nil && previewIdentity.MatchString(owner.PreviewID) && owner.Generation > 0
}

// PreviewSource is supplied only by the authenticated PR lifecycle adapter.
// Its gates name the exact verified head and durable project policy.
type PreviewSource struct {
	Owner        PreviewOwner         `json:"owner"`
	HeadRevision uint64               `json:"head_revision"`
	Commit       string               `json:"commit"`
	Conditions   []keyvalue.Condition `json:"conditions"`
}

func (source PreviewSource) valid() bool {
	if !source.Owner.valid() || source.HeadRevision == 0 || !commitPattern.MatchString(source.Commit) ||
		source.Commit == strings.Repeat("0", 40) || len(source.Conditions) == 0 ||
		len(source.Conditions) > maximumPreviewGuards {
		return false
	}
	for _, guard := range source.Conditions {
		if guard.Key == "" || guard.ModRevision < 0 || guard.Prefix && guard.ModRevision != 0 {
			return false
		}
	}
	return true
}

func previewOwnerKey(serviceID string) string { return root + "preview-owners/" + serviceID }
func previewGenerationKey(id string, generation uint64) string {
	return root + "preview-generations/" + id + "/" + strconv.FormatUint(generation, 10)
}
func previewRunKey(runID string) string { return root + "preview-authority/" + runID }

func (service *Service) EnsurePreviewBinding(ctx context.Context, owner PreviewOwner, binding Binding,
	guards []keyvalue.Condition,
) error {
	if !owner.valid() || binding.Target != owner.Target || len(guards) == 0 || binding.Automatic ||
		binding.RequireApproval || binding.InheritRunnerDefault || !binding.RunnerSelector().Valid() {
		return previewDenied()
	}
	current, guard, err := service.repository.readPreviewOwner(ctx, owner.Target.ServiceID)
	if err != nil {
		return err
	}
	generation, held, err := service.PreviewGeneration(ctx, owner.PreviewID, owner.Generation)
	if err != nil {
		return err
	}
	if guard.ModRevision > 0 {
		captured, err := service.GetBinding(ctx, owner.Target.ServiceID)
		if err != nil {
			return err
		}
		if current != owner || generation != owner || held.ModRevision != guard.ModRevision ||
			!captured.Binding.Equal(binding) {
			return previewDenied()
		}
		return nil
	}
	if held.ModRevision != 0 {
		return previewDenied()
	}
	raw, err := recordcodec.Encode(previewOwnerKind, owner)
	if err != nil {
		return err
	}
	_, err = service.Bind(ctx, binding, 0, func(Binding) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
		return append(slices.Clone(guards), held), []keyvalue.Mutation{put(guard.Key, raw), put(held.Key, raw)}, nil
	})
	return err
}

// BeginVerifiedPreview reuses native Run acceptance without resolving the
// mutable branch used by ordinary deployment. The trusted workflow pin remains
// independently verified by the dispatcher and the job exchange.
func (service *Service) BeginVerifiedPreview(
	ctx context.Context,
	source PreviewSource,
	requestID string,
	admissionGuards []keyvalue.Condition,
) (Run, error) {
	if !source.valid() || len(source.Conditions) >= maximumPreviewGuards || !keyPattern.MatchString(requestID) ||
		!strings.HasPrefix(requestID, "pr-preview.release.") {
		return Run{}, previewDenied()
	}
	serviceID := source.Owner.Target.ServiceID
	owner, guard, err := service.repository.readPreviewOwner(ctx, serviceID)
	if err != nil {
		return Run{}, err
	}
	if owner != source.Owner || guard.ModRevision <= 0 {
		return Run{}, previewDenied()
	}
	input := StartInput{IdempotencyKey: requestID, ExpectedCommit: source.Commit}
	captured, err := service.repository.admission(ctx, serviceID, input)
	if err != nil {
		return Run{}, err
	}
	if captured.replay != nil {
		receipt, err := service.previewRun(ctx, captured.replay.ID, 0)
		if err != nil {
			return Run{}, err
		}
		if receipt.source.Owner != source.Owner || receipt.source.HeadRevision != source.HeadRevision ||
			receipt.source.Commit != source.Commit || !receipt.view.isLatest {
			return Run{}, previewDenied()
		}
		return receipt.view.run, nil
	}
	if captured.binding.Binding.Target != owner.Target || captured.lock != 0 ||
		captured.binding.Binding.InheritRunnerDefault || !captured.binding.Binding.RunnerSelector().Valid() {
		return Run{}, previewDenied()
	}
	if captured.headID != "" {
		prior, err := service.previewRun(ctx, captured.headID, captured.readRevision)
		if err != nil {
			return Run{}, err
		}
		if prior.source.Owner != owner || prior.source.HeadRevision >= source.HeadRevision ||
			!prior.view.run.Phase.terminal() {
			return Run{}, previewDenied()
		}
	}
	source.Conditions = append(slices.Clone(source.Conditions), guard)
	raw, err := recordcodec.Encode(previewRunKind, source)
	if err != nil {
		return Run{}, err
	}
	return service.beginWithSource(ctx, captured, input, ids.New(ids.KindOperation), source.Commit,
		[]RunEffects{func(run Run) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
			key := previewRunKey(run.ID)
			guards := append(slices.Clone(source.Conditions), admissionGuards...)
			return append(guards, condition(key, 0)), []keyvalue.Mutation{put(key, raw)}, nil
		}})
}

func (repository *Repository) readPreviewOwner(
	ctx context.Context,
	serviceID string,
) (PreviewOwner, keyvalue.Condition, error) {
	key := previewOwnerKey(serviceID)
	result, err := repository.store.Get(ctx, key)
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
	owner, err := recordcodec.Decode[PreviewOwner](row.Value, previewOwnerKind)
	if err != nil || !owner.valid() || owner.Target.ServiceID != serviceID || row.Key != key ||
		row.ModRevision <= 0 || row.ModRevision > result.ReadRevision {
		return PreviewOwner{}, keyvalue.Condition{}, previewDenied()
	}
	return owner, guard, nil
}

func previewDenied() error {
	return errs.New(errs.KindRequestForbidden, "PR preview delivery authority changed")
}
