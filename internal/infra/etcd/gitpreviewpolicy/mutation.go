package gitpreviewpolicy

import (
	"context"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type Change struct {
	ReadRevision int64
	Conditions   []keyvalue.Condition
	Mutations    []keyvalue.Mutation
}

// PrepareSave is called with the reviewed operator decision and the revision
// they inspected. The Controller joins preset and pool ownership comparisons
// to the same transaction before committing the opt-in.
func (repository *Repository) PrepareSave(ctx context.Context, decision policy.Policy,
	expectedRevision int64,
) (Change, error) {
	return repository.PrepareSaveAt(ctx, decision, expectedRevision, 0)
}

func (repository *Repository) PrepareSaveAt(ctx context.Context, decision policy.Policy,
	expectedRevision, readRevision int64,
) (Change, error) {
	if err := decision.Validate(); err != nil {
		return Change{}, err
	}
	current, err := repository.Lookup(ctx, decision.ProjectID, readRevision)
	if err != nil {
		return Change{}, err
	}
	if current.Revision != expectedRevision {
		return Change{}, changed()
	}
	guards, err := repository.authority(ctx, decision, current.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	change := Change{ReadRevision: current.ReadRevision, Conditions: append(guards, current.Condition())}
	sameSource := current.Found() && current.Policy.Source == decision.Source
	if current.Found() && !sameSource {
		if err := repository.appendIndexChange(ctx, &change, current.Policy, true, false, current.ReadRevision); err != nil {
			return Change{}, err
		}
	}
	if err := repository.appendIndexChange(ctx, &change, decision, sameSource, true, current.ReadRevision); err != nil {
		return Change{}, err
	}
	value, err := recordcodec.Encode(policyKind, decision)
	if err != nil {
		return Change{}, err
	}
	change.Mutations = append(change.Mutations, keyvalue.Mutation{
		Type: keyvalue.MutationPut, Key: PolicyKey(decision.ProjectID), Value: value,
	})
	return change, nil
}

// PrepareRemove withdraws only future authorization and wake-up discovery. The
// owner can withdraw after connection revocation. Resource/cleanup ownership is
// separately retained by the Preview lifecycle and is not modified here.
func (repository *Repository) PrepareRemove(ctx context.Context, projectID string,
	expectedRevision int64,
) (Change, error) {
	return repository.PrepareRemoveAt(ctx, projectID, expectedRevision, 0)
}

func (repository *Repository) PrepareRemoveAt(ctx context.Context, projectID string,
	expectedRevision, readRevision int64,
) (Change, error) {
	current, err := repository.Lookup(ctx, projectID, readRevision)
	if err != nil {
		return Change{}, err
	}
	if !current.Found() || current.Revision != expectedRevision {
		return Change{}, changed()
	}
	change := Change{ReadRevision: current.ReadRevision, Conditions: []keyvalue.Condition{current.Condition()}}
	if err := repository.appendIndexChange(ctx, &change, current.Policy, true, false, current.ReadRevision); err != nil {
		return Change{}, err
	}
	change.Mutations = append(change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: PolicyKey(projectID)})
	return change, nil
}

func (repository *Repository) appendIndexChange(ctx context.Context, change *Change, value policy.Policy,
	wasMember, member bool, revision int64,
) error {
	guard, mutation, err := repository.changeIndex(ctx, value.Source, value.ProjectID, wasMember, member, revision)
	if err != nil {
		return err
	}
	change.Conditions = append(change.Conditions, guard)
	change.Mutations = append(change.Mutations, mutation)
	return nil
}
