package publicingress

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type hierarchyClaimReader interface {
	claimReader
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
}

// PrepareHierarchyDeletionFence joins the captured subtree with the same
// hostname generation compared by a Host Begin. A Host that claims a
// descendant first blocks deletion. Deletion that wins the compare invalidates
// the Host's stale review before it can acquire durable pending ownership.
func PrepareHierarchyDeletionFence(
	ctx context.Context, reader hierarchyClaimReader, environmentIDs []string, revision int64,
) (workqueue.Change, error) {
	environments := make(map[string]struct{}, len(environmentIDs))
	for _, environmentID := range environmentIDs {
		if _, err := RequireEnvironmentRouterUnclaimed(ctx, reader, environmentID, revision); err != nil {
			return workqueue.Change{}, err
		}
		environments[environmentID] = struct{}{}
	}
	generation, err := HostnameClaimGenerationCondition(ctx, reader, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	// Still compare and advance the generation for an empty subtree, since a
	// new descendant can be created after capture and before the tombstone.
	if len(environments) != 0 {
		if err := requireClaimedSubtreeAbsent(ctx, reader, environments, revision); err != nil {
			return workqueue.Change{}, err
		}
	}
	mutation, err := claimGenerationMutation()
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{generation}, Mutations: []keyvalue.Mutation{mutation}}, nil
}

func requireClaimedSubtreeAbsent(
	ctx context.Context, reader hierarchyClaimReader, environments map[string]struct{}, revision int64,
) error {
	var cursor string
	for {
		page, err := reader.Range(ctx, keyvalue.RangeRequest{
			Prefix: claimPrefix, StartExclusive: cursor, Revision: revision, Limit: keyvalue.MaximumPageLimit,
		})
		if err != nil {
			return err
		}
		if page == nil {
			return recordcodec.CorruptRecord()
		}
		next, err := checkClaimedSubtreePage(page, cursor, environments, revision)
		keyvalue.ClearRangeValues(page.Values)
		if err != nil || !page.More {
			return err
		}
		cursor = next
	}
}

func checkClaimedSubtreePage(
	page *keyvalue.RangeResult, cursor string, environments map[string]struct{}, revision int64,
) (string, error) {
	if page.ReadRevision != revision || len(page.Values) > keyvalue.MaximumPageLimit ||
		page.More && len(page.Values) == 0 {
		return "", recordcodec.CorruptRecord()
	}
	for _, entry := range page.Values {
		hostname, prefixed := strings.CutPrefix(entry.Key, claimPrefix)
		if !prefixed || !dnsname.Valid(hostname) || entry.Key <= cursor {
			return "", recordcodec.CorruptRecord()
		}
		claim, err := decodeHostnameOwner(entry.Key, &entry, revision)
		if err != nil {
			return "", err
		}
		if _, belongs := environments[claim.EnvironmentID]; belongs {
			return "", errs.New(
				errs.KindResourceInUse,
				"withdraw the Host public ingress publication before deleting its Environment",
			)
		}
		cursor = entry.Key
	}
	return cursor, nil
}

// RequireActivePublicationEnvironment checks the exact ancestry at the same
// revision as the Host hostname-generation compare. The deleting primary and
// generation advance are atomic, so stale capture cannot be used at Begin.
func RequireActivePublicationEnvironment(
	ctx context.Context, reader claimReader, environmentID string, revision int64,
) error {
	environment, err := readPublicationOwner(
		ctx,
		reader,
		hierarchy.EnvironmentKey(environmentID),
		revision,
		hierarchy.DecodeEnvironment,
	)
	if err != nil {
		return err
	}
	if environment.ID != environmentID || environment.ProvisioningState != hierarchy.EnvironmentProvisioningReady ||
		environment.DeletionTaskID != "" {
		return inactivePublicationHierarchy()
	}
	project, err := readPublicationOwner(
		ctx,
		reader,
		hierarchy.ProjectKey(environment.ProjectID),
		revision,
		hierarchy.DecodeProject,
	)
	if err != nil {
		return err
	}
	if project.ID != environment.ProjectID || project.DeletionTaskID != "" {
		return inactivePublicationHierarchy()
	}
	if project.TenantID == "" {
		return nil
	}
	tenant, err := readPublicationOwner(
		ctx,
		reader,
		hierarchy.TenantKey(project.TenantID),
		revision,
		hierarchy.DecodeTenant,
	)
	if err != nil {
		return err
	}
	if tenant.ID != project.TenantID || tenant.DeletionTaskID != "" {
		return inactivePublicationHierarchy()
	}
	return nil
}

func readPublicationOwner[T any](
	ctx context.Context, reader claimReader, key string, revision int64, decode func([]byte) (T, error),
) (T, error) {
	var zero T
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return zero, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return zero, inactivePublicationHierarchy()
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision {
		return zero, recordcodec.CorruptRecord()
	}
	return decode(value.Value)
}

func inactivePublicationHierarchy() error {
	return errs.New(errs.KindStateConflict, "public ingress requires an active Environment, Project and Tenant")
}
