// Package operatorchatsecret resolves exact secret metadata and fences one
// approved use against the native secret and hierarchy records.
package operatorchatsecret

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/secrets"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Store interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

type Resolver struct {
	store     Store
	protector *secretvalue.Protector
}

// Scope must come from the current authenticated operator grant. Its zero
// value permits no secret. A Platform grant requires global Tenant authority.
type Scope struct {
	TenantIDs     []string
	AllTenants    bool
	AllowPlatform bool
}

type Metadata struct {
	ID        string
	Key       string
	ProjectID string
	TenantID  string
	Scope     core.SecretScope
}

// Reference is an exact metadata capture, with no secret bytes. It is not an
// approval. The caller must consume a distinct, exact one-use approval before
// passing it to Use.
type Reference struct {
	metadata        Metadata
	secretRevision  int64
	valueRevision   int64
	projectRevision int64
	tenantRevision  int64
}

func (reference Reference) Metadata() Metadata { return reference.metadata }

func New(store Store, protector *secretvalue.Protector) (*Resolver, error) {
	if store == nil || protector == nil {
		return nil, errs.New(errs.KindInternal, "Approved Secret access requires storage and a Secret protector")
	}
	return &Resolver{store: store, protector: protector}, nil
}

// Resolve reads only metadata by stable ID. Secret value bytes are not needed
// to present or capture an approval.
func (resolver *Resolver) Resolve(ctx context.Context, scope Scope, id string) (Reference, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return Reference{}, err
	}
	if ids.Validate(ids.KindSecret, id) != nil {
		return Reference{}, unavailable()
	}
	read, err := resolver.read(ctx, 0, secrets.RecordKey(id), secretFence(id))
	if err != nil {
		return Reference{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil || read.Values[1] != nil {
		return Reference{}, unavailable()
	}
	record, err := secrets.DecodeRecord(read.Values[0].Value)
	if err != nil || record.Secret.ID != id {
		return Reference{}, unavailable()
	}

	secret := record.Secret
	reference := Reference{
		metadata:       Metadata{ID: id, Key: secret.Key, ProjectID: secret.ProjectID, Scope: secret.Scope},
		secretRevision: read.Values[0].ModRevision,
		// Native creation and rotation publish both keys in the same revision.
		// Use checks both keys independently before decoding the value.
		valueRevision: read.Values[0].ModRevision,
	}
	if secret.Scope == core.SecretScopeProject {
		if err := resolver.captureOwnership(ctx, scope, read.ReadRevision, &reference); err != nil {
			return Reference{}, err
		}
	}
	if !scope.allows(reference.metadata) {
		return Reference{}, unavailable()
	}
	return reference, nil
}

func (resolver *Resolver) captureOwnership(ctx context.Context, scope Scope, revision int64, ref *Reference) error {
	projectID := ref.metadata.ProjectID
	projectRead, err := resolver.read(ctx, revision, hierarchy.ProjectKey(projectID), projectFence(projectID))
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(projectRead.Values)
	if projectRead.Values[0] == nil || projectRead.Values[1] != nil {
		return unavailable()
	}
	project, err := hierarchy.DecodeProject(projectRead.Values[0].Value)
	if err != nil || project.ID != projectID || project.DeletionTaskID != "" {
		return unavailable()
	}
	ref.projectRevision = projectRead.Values[0].ModRevision
	ref.metadata.TenantID = project.TenantID
	if !scope.allows(ref.metadata) {
		return unavailable()
	}
	if project.Kind == hierarchy.ProjectKindBacking {
		return nil
	}
	tenantID := project.TenantID
	tenantRead, err := resolver.read(ctx, revision, hierarchy.TenantKey(tenantID), tenantFence(tenantID))
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(tenantRead.Values)
	if tenantRead.Values[0] == nil || tenantRead.Values[1] != nil {
		return unavailable()
	}
	tenant, err := hierarchy.DecodeTenant(tenantRead.Values[0].Value)
	if err != nil || tenant.ID != tenantID || tenant.DeletionTaskID != "" {
		return unavailable()
	}
	ref.tenantRevision = tenantRead.Values[0].ModRevision
	return nil
}

// Use linearizes against rotations and ownership changes with one current
// native GetMany transaction. It neither retries nor exposes the stored value
// except to the trusted typed consumer, which must not retain or export bytes.
func (resolver *Resolver) Use(
	ctx context.Context, scope Scope, reference Reference, consume secretvalue.PlaintextConsumer,
) error {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return err
	}
	target := reference.metadata
	if consume == nil || reference.secretRevision <= 0 || !scope.allows(target) {
		return unavailable()
	}
	keys := []string{secrets.RecordKey(target.ID), secrets.ValueKey(target.ID), secretFence(target.ID)}
	revisions := []int64{reference.secretRevision, reference.valueRevision, 0}
	if target.ProjectID != "" {
		keys = append(keys, hierarchy.ProjectKey(target.ProjectID), projectFence(target.ProjectID))
		revisions = append(revisions, reference.projectRevision, 0)
	}
	if target.TenantID != "" {
		keys = append(keys, hierarchy.TenantKey(target.TenantID), tenantFence(target.TenantID))
		revisions = append(revisions, reference.tenantRevision, 0)
	}
	read, err := resolver.read(ctx, 0, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(read.Values)
	for index, value := range read.Values {
		if revisions[index] == 0 && value != nil ||
			revisions[index] > 0 && (value == nil || value.ModRevision != revisions[index]) {
			return unavailable()
		}
	}
	record, err := secrets.DecodeRecord(read.Values[0].Value)
	if err != nil || record.Secret.ID != target.ID || record.Secret.Key != target.Key ||
		record.Secret.ProjectID != target.ProjectID || record.Secret.Scope != target.Scope {
		return unavailable()
	}
	stored, err := secrets.DecodeStoredValue(read.Values[1].Value)
	if err != nil || secrets.ValidateSecretValueBinding(record, stored) != nil {
		clear(stored.Ciphertext)
		return unavailable()
	}
	envelope, err := secretvalue.RestoreOwned(secretvalue.Metadata{
		Version: secretvalue.EnvelopeVersion(stored.EnvelopeVersion),
		Cipher:  secretvalue.CipherSuite(stored.Cipher),
		Digest: secretvalue.Digest{
			Algorithm: secretvalue.DigestAlgorithm(stored.DigestAlgorithm),
			Value:     stored.CiphertextSHA256,
		},
	}, stored.Ciphertext)
	if err != nil {
		return unavailable()
	}
	// OpenOwned checks cancellation before taking ownership; clear on every exit.
	defer envelope.Clear()
	clear(read.Values[1].Value)
	return resolver.protector.OpenOwned(ctx, &envelope, consume)
}

func (resolver *Resolver) read(ctx context.Context, revision int64, keys ...string) (*keyvalue.GetManyResult, error) {
	read, err := resolver.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	valid := err == nil && read != nil && read.ReadRevision > 0 && read.ResponseRevision >= read.ReadRevision &&
		len(read.Values) == len(keys) && (revision == 0 && read.ResponseRevision == read.ReadRevision ||
		revision == read.ReadRevision)
	if valid {
		for i, value := range read.Values {
			if value != nil &&
				(value.Key != keys[i] || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision) {
				valid = false
				break
			}
		}
	}
	if !valid {
		if read != nil {
			keyvalue.ClearValues(read.Values)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, unavailable()
	}
	return read, nil
}

func (scope Scope) allows(target Metadata) bool {
	if target.TenantID == "" {
		return scope.AllTenants && scope.AllowPlatform
	}
	return scope.AllTenants || slices.Contains(scope.TenantIDs, target.TenantID)
}

func secretFence(id string) string {
	return deletions.TombstoneKey(string(deletions.DeletionTargetSecret), id)
}

func projectFence(id string) string {
	return deletions.TombstoneKey(string(deletions.DeletionTargetProject), id)
}

func tenantFence(id string) string {
	return deletions.TombstoneKey(string(deletions.DeletionTargetTenant), id)
}

func unavailable() error {
	return errs.New(errs.KindSecretNotFound, "Approved Secret is unavailable or has changed")
}
