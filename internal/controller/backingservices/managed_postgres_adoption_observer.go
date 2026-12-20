package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type ManagedPostgresAdoptionObservation struct {
	Proof      executionplan.ManagedPostgresAdoptionPreflight
	Conditions []keyvalue.Condition
}

type ManagedPostgresAdoptionObserver func(context.Context, ManagedPostgresAdoptionSource) (ManagedPostgresAdoptionObservation, error)

type managedPostgresAdoptionChannel interface {
	ObserveManagedPostgresAdoption(
		context.Context,
		workexecution.Identity,
		[16]byte,
		string,
		*agentpb.ObservePostgresRecoveryCatalog,
	) (
		executionplan.ManagedPostgresAdoptionPreflight, error,
	)
}

// NewManagedPostgresAdoptionObserver binds the preflight to the active Agent
// process and settled runtime intent before requesting the protected read.
func NewManagedPostgresAdoptionObserver(placement *hostplacement.Resolver, channel managedPostgresAdoptionChannel,
	planner *backupplanning.Planner, volumeRoot string,
) (ManagedPostgresAdoptionObserver, error) {
	if placement == nil || channel == nil || planner == nil {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL adoption observation dependencies are incomplete")
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	return func(ctx context.Context, source ManagedPostgresAdoptionSource) (ManagedPostgresAdoptionObservation, error) {
		var zero ManagedPostgresAdoptionObservation
		target, subnet, err := openManagedPostgresAdoptionTarget(source, volumeRoot)
		if err != nil {
			return zero, err
		}
		request, guards, err := planner.ReadPostgresManagedAdoptionAuthority(ctx, source.Owner, target, subnet)
		if err != nil {
			return zero, err
		}
		wire, err := executionplan.EncodePostgresRecoveryCatalogRequest(request, volumeRoot)
		if err != nil {
			return zero, err
		}
		selected, err := placement.Resolve(
			ctx,
			target.Predecessor.HostID,
			source.Owner.ReadRevision,
			workexecution.BackingChange,
		)
		if err != nil {
			return zero, err
		}
		proof, err := channel.ObserveManagedPostgresAdoption(
			ctx,
			selected.Identity,
			selected.ProcessGeneration,
			volumeRoot,
			wire,
		)
		if err != nil {
			return zero, err
		}
		if proof.Actor != selected.Identity || proof.Validate(target, subnet) != nil {
			return zero, invalidManagedPostgresAdoptionSource()
		}
		guards, err = keyvalue.MergeExactGuards(guards, selected.Conditions)
		if err != nil {
			return zero, err
		}
		return ManagedPostgresAdoptionObservation{Proof: proof, Conditions: guards}, nil
	}, nil
}

func openManagedPostgresAdoptionTarget(source ManagedPostgresAdoptionSource, volumeRoot string) (
	executionplan.PostgresRecoveryCatalogTarget, netip.Prefix, error,
) {
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(
		source.PriorRuntimeBytes,
		source.PriorRuntime,
		volumeRoot,
	)
	subnet, parseErr := netip.ParsePrefix(source.ConsumerZone.Subnet)
	original, owner := target.Predecessor.Target, source.Owner
	if err != nil || parseErr != nil || !executionplan.ValidManagedPostgresAdoptionSubnet(subnet) ||
		source.ConsumerZone.Subnet != subnet.String() || source.ConsumerZone.ID != owner.BackingNetworkID ||
		target.Predecessor.ConsumerNetworkID != source.ConsumerZone.ID || original.ProjectID != owner.ProjectID ||
		original.EnvironmentID != owner.EnvironmentID || original.ServiceID != owner.ServiceID ||
		original.DataVolumeID != source.Volume.ID || original.DataVolumeKey != source.Volume.Key {
		return executionplan.PostgresRecoveryCatalogTarget{}, netip.Prefix{}, invalidManagedPostgresAdoptionSource()
	}
	return target, subnet, nil
}

func sealManagedPostgresAdoptionObservation(
	source ManagedPostgresAdoptionSource,
	observed ManagedPostgresAdoptionObservation,
	volumeRoot string,
	sentAt, receivedAt time.Time,
) (ManagedPostgresAdoptionSource, error) {
	var zero ManagedPostgresAdoptionSource
	target, subnet, err := openManagedPostgresAdoptionTarget(source, volumeRoot)
	const clockSkew = 2 * time.Second
	if err != nil || observed.Proof.Validate(target, subnet) != nil ||
		observed.Proof.StableAlias != source.StableAlias ||
		observed.Proof.ObservedAt.Before(sentAt.Add(-clockSkew)) ||
		observed.Proof.ObservedAt.After(receivedAt.Add(clockSkew)) ||
		source.Reference.Validate() != nil ||
		len(observed.Conditions) == 0 {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	guards, err := changeledger.JoinPostgresCredentialReadConditions(source.Conditions, observed.Conditions)
	if err != nil {
		return zero, err
	}
	reference, err := managedPostgresAdoptionObservationReference(
		source.Reference,
		source.Owner.ReadRevision,
		observed.Proof,
		guards,
	)
	if err != nil {
		return zero, err
	}
	source.readReference, source.Reference = source.Reference, reference
	source.Preflight, source.Conditions = observed.Proof, guards
	return source, nil
}

func managedPostgresAdoptionObservationReference(source workexecution.Input, revision int64,
	proof executionplan.ManagedPostgresAdoptionPreflight, guards []keyvalue.Condition,
) (workexecution.Input, error) {
	raw, err := json.Marshal(struct {
		Source       workexecution.Input
		ReadRevision int64
		Physical     executionplan.ManagedPostgresAdoptionPreflight
		Conditions   []keyvalue.Condition
	}{Source: source, ReadRevision: revision, Physical: proof, Conditions: guards})
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(append([]byte("groundplane/managed-postgres-adoption-preflight/v1\x00"), raw...))
	source.SHA256 = hex.EncodeToString(digest[:])
	return source, nil
}
