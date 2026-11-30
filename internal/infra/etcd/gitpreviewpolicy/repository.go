// Package gitpreviewpolicy persists one opt-in per destination project and
// its derived source index for signed pull-request wake-ups.
package gitpreviewpolicy

import (
	"context"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const policyKind = "git-preview-policy"
const policyPrefix = "/v1/records/git-preview-policies/"

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
}

type Repository struct {
	store       Reader
	connections *githubconnection.Repository
}

func NewRepository(store Reader, connections *githubconnection.Repository) (*Repository, error) {
	if store == nil || connections == nil {
		return nil, errs.New(errs.KindInternal, "Preview policy storage and GitHub connections are required")
	}
	return &Repository{store: store, connections: connections}, nil
}

type Snapshot struct {
	Policy       policy.Policy
	Revision     int64
	ReadRevision int64
}

// Condition fences the exact positive policy used to plan new effects.
func (snapshot Snapshot) Condition() keyvalue.Condition {
	return keyvalue.Condition{Key: PolicyKey(snapshot.Policy.ProjectID), ModRevision: snapshot.Revision}
}

func (snapshot Snapshot) Found() bool { return snapshot.Revision > 0 }

func PolicyKey(projectID string) string { return policyPrefix + projectID }

func (repository *Repository) Lookup(ctx context.Context, projectID string, revision int64) (Snapshot, error) {
	if ids.Validate(ids.KindProject, projectID) != nil {
		return Snapshot{}, errs.New(errs.KindValidationFailed, "Preview policy requires a destination project")
	}
	read, err := repository.read(ctx, revision, PolicyKey(projectID))
	if err != nil {
		return Snapshot{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	return decodePolicy(read.Values[0], projectID, read.ReadRevision)
}

// ReadApprovedRuntimeSecrets reads the policy already pinned by native Preview
// authority. It does not look up or decrypt GitHub or application credentials.
func ReadApprovedRuntimeSecrets(ctx context.Context, store Reader, projectID string, revision int64,
	guards []keyvalue.Condition,
) (Snapshot, error) {
	if revision <= 0 || store == nil {
		return Snapshot{}, changed()
	}
	repository := Repository{store: store}
	policy, err := repository.Lookup(ctx, projectID, revision)
	if err != nil {
		return Snapshot{}, err
	}
	if !policy.Found() {
		return Snapshot{}, changed()
	}
	for _, guard := range guards {
		if guard == policy.Condition() {
			return policy, nil
		}
	}
	return Snapshot{}, changed()
}

func decodePolicy(row *keyvalue.KeyValue, projectID string, revision int64) (Snapshot, error) {
	if row == nil {
		return Snapshot{Policy: policy.Policy{ProjectID: projectID}, ReadRevision: revision}, nil
	}
	value, err := recordcodec.Decode[policy.Policy](row.Value, policyKind)
	if err != nil || value.Validate() != nil || value.ProjectID != projectID || row.Key != PolicyKey(projectID) {
		return Snapshot{}, corrupt()
	}
	return Snapshot{Policy: value, Revision: row.ModRevision, ReadRevision: revision}, nil
}

func (repository *Repository) read(
	ctx context.Context,
	revision int64,
	keys ...string,
) (*keyvalue.GetManyResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return nil, err
	}
	if revision < 0 {
		return nil, errs.New(errs.KindValidationFailed, "Preview policy read revision is invalid")
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, corrupt()
	}
	valid := read.ReadRevision > 0 && (revision == 0 || revision == read.ReadRevision) && len(read.Values) == len(keys)
	if valid {
		for i, row := range read.Values {
			if row != nil && (row.Key != keys[i] || row.ModRevision <= 0 || row.ModRevision > read.ReadRevision) {
				valid = false
				break
			}
		}
	}
	if !valid {
		keyvalue.ClearValues(read.Values)
		return nil, corrupt()
	}
	return read, nil
}

func corrupt() error { return errs.New(errs.KindInternal, "Preview policy index or record is invalid") }

func changed() error {
	return errs.New(errs.KindStateConflict, "Preview policy or its authorization changed")
}
