package gitpreviewpolicy

import (
	"context"
	"slices"
	"strconv"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	sourceKind             = "git-preview-policy-source"
	maximumIndexedProjects = 64
)

type sourceIndex struct {
	Source     policy.Source `json:"source"`
	ProjectIDs []string      `json:"project_ids"`
}

type SourceIndex struct {
	Policies     []Snapshot
	Condition    keyvalue.Condition
	ReadRevision int64
}

func SourceIndexKey(source policy.Source) string {
	return "/v1/indexes/git-preview-policies/by-source/" + string(source.ScopeKind) + "/" + source.ScopeID +
		"/" + source.ConnectionID + "/" + strconv.FormatUint(source.Generation, 10) +
		"/" + strconv.FormatInt(source.InstallationID, 10) + "/" + strconv.FormatInt(source.RepositoryID, 10)
}

// Find returns bounded discovery candidates. A signed wake-up identifies a
// source, not the live PR base or authority to start effects.
func (repository *Repository) Find(ctx context.Context, source policy.Source, revision int64) (SourceIndex, error) {
	if err := source.Validate(); err != nil {
		return SourceIndex{}, err
	}
	index, condition, at, err := repository.readIndex(ctx, source, revision)
	if err != nil {
		return SourceIndex{}, err
	}
	result := SourceIndex{Condition: condition, ReadRevision: at}
	if len(index.ProjectIDs) == 0 {
		return result, nil
	}
	keys := make([]string, len(index.ProjectIDs))
	for i, id := range index.ProjectIDs {
		keys[i] = PolicyKey(id)
	}
	read, err := repository.read(ctx, at, keys...)
	if err != nil {
		return SourceIndex{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	result.Policies = make([]Snapshot, len(keys))
	for i, id := range index.ProjectIDs {
		current, err := decodePolicy(read.Values[i], id, at)
		if err != nil || !current.Found() || current.Policy.Source != source ||
			current.Revision > condition.ModRevision {
			return SourceIndex{}, corrupt()
		}
		result.Policies[i] = current
	}
	return result, nil
}

func (repository *Repository) readIndex(ctx context.Context, source policy.Source,
	revision int64,
) (sourceIndex, keyvalue.Condition, int64, error) {
	key := SourceIndexKey(source)
	read, err := repository.read(ctx, revision, key)
	if err != nil {
		return sourceIndex{}, keyvalue.Condition{}, 0, err
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	condition := keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(row)}
	if row == nil {
		return sourceIndex{Source: source}, condition, read.ReadRevision, nil
	}
	value, err := recordcodec.Decode[sourceIndex](row.Value, sourceKind)
	if err != nil || value.Source != source || len(value.ProjectIDs) == 0 ||
		len(value.ProjectIDs) > maximumIndexedProjects {
		return sourceIndex{}, keyvalue.Condition{}, 0, corrupt()
	}
	for i, id := range value.ProjectIDs {
		if ids.Validate(ids.KindProject, id) != nil || i != 0 && value.ProjectIDs[i-1] >= id {
			return sourceIndex{}, keyvalue.Condition{}, 0, corrupt()
		}
	}
	return value, condition, read.ReadRevision, nil
}

func (repository *Repository) changeIndex(
	ctx context.Context, source policy.Source, projectID string, wasMember, member bool, at int64,
) (keyvalue.Condition, keyvalue.Mutation, error) {
	index, condition, _, err := repository.readIndex(ctx, source, at)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, err
	}
	position, found := slices.BinarySearch(index.ProjectIDs, projectID)
	if found != wasMember {
		return keyvalue.Condition{}, keyvalue.Mutation{}, corrupt()
	}
	switch {
	case member && !found:
		if len(index.ProjectIDs) >= maximumIndexedProjects {
			return keyvalue.Condition{}, keyvalue.Mutation{},
				errs.New(errs.KindResourceInUse, "The GitHub source has reached its preview project limit")
		}
		index.ProjectIDs = slices.Insert(index.ProjectIDs, position, projectID)
	case !member:
		index.ProjectIDs = slices.Delete(index.ProjectIDs, position, position+1)
	}
	if len(index.ProjectIDs) == 0 {
		return condition, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: condition.Key}, nil
	}
	value, err := recordcodec.Encode(sourceKind, index)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, err
	}
	return condition, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: condition.Key, Value: value}, nil
}
