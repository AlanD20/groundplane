package executionplan

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maximumPostgresRecoveryCatalogTargetBytes = 12 * 1024

// PostgresRecoveryCatalogTarget binds the read-only catalog operation to one
// exact protected runtime. The host opens the applied artifact separately.
type PostgresRecoveryCatalogTarget struct {
	Predecessor    backingchange.DirectPredecessor
	PriorReference workexecution.Input
	Managed        ManagedPostgresRecoveryCatalogTarget
}

// ManagedPostgresRecoveryCatalogTarget pins the current durable installation.
// Previous, when present, is the exact retained inactive peer allowed by the
// installed topology history. It is never a substitute for the live primary.
type ManagedPostgresRecoveryCatalogTarget struct {
	Topology              backingchange.ManagedPostgresTopology
	InstallationRevision  int64
	InstallationSHA256    string
	InstallationReference workexecution.Input
	Previous              backingchange.ManagedPostgresTopology
}

type managedPostgresRecoveryCatalogWire struct {
	Installation    ManagedPostgresRecoveryCatalogTarget `json:"managed_postgres_catalog_v1"`
	ServingRevision int64                                `json:"serving_revision"`
	VolumeDirectory string                               `json:"volume_directory"`
}

func CaptureManagedPostgresRecoveryCatalogTarget(inputID, volumeRoot, volumeDirectory string, servingRevision int64,
	managed ManagedPostgresRecoveryCatalogTarget,
) (PostgresRecoveryCatalogTarget, error) {
	target := PostgresRecoveryCatalogTarget{
		Predecessor: managed.predecessor(servingRevision, volumeDirectory),
		Managed:     managed,
	}
	encoded, err := canonicalPostgresRecoveryCatalogTarget(target, volumeRoot)
	if err != nil {
		return PostgresRecoveryCatalogTarget{}, err
	}
	target.PriorReference = instanceRestoreArtifactReference(inputID, encoded)
	return target, target.PriorReference.Validate()
}

func OpenPostgresRecoveryCatalogTarget(encoded []byte, reference workexecution.Input, volumeRoot string) (
	PostgresRecoveryCatalogTarget, error,
) {
	target, err := parsePostgresRecoveryCatalogTarget(encoded, reference)
	if err != nil {
		return PostgresRecoveryCatalogTarget{}, invalidPostgresRecoveryCatalogTarget()
	}
	canonical, err := canonicalPostgresRecoveryCatalogTarget(target, volumeRoot)
	if err != nil || !bytes.Equal(canonical, encoded) ||
		instanceRestoreArtifactReference(reference.ID, canonical) != reference {
		return PostgresRecoveryCatalogTarget{}, invalidPostgresRecoveryCatalogTarget()
	}
	return target, nil
}

func parsePostgresRecoveryCatalogTarget(
	encoded []byte,
	reference workexecution.Input,
) (PostgresRecoveryCatalogTarget, error) {
	var target PostgresRecoveryCatalogTarget
	if len(encoded) == 0 || len(encoded) > maximumPostgresRecoveryCatalogTargetBytes || reference.Validate() != nil {
		return target, invalidPostgresRecoveryCatalogTarget()
	}
	var managed managedPostgresRecoveryCatalogWire
	if json.Unmarshal(encoded, &managed) != nil {
		return target, invalidPostgresRecoveryCatalogTarget()
	}
	target.PriorReference = reference
	if managed.Installation != (ManagedPostgresRecoveryCatalogTarget{}) {
		target.Managed = managed.Installation
		target.Predecessor = target.Managed.predecessor(managed.ServingRevision, managed.VolumeDirectory)
	} else if len(encoded) > maximumBackingPredecessorBytes || json.Unmarshal(encoded, &target.Predecessor) != nil {
		return PostgresRecoveryCatalogTarget{}, invalidPostgresRecoveryCatalogTarget()
	}
	return target, nil
}

func canonicalPostgresRecoveryCatalogTarget(target PostgresRecoveryCatalogTarget, volumeRoot string) ([]byte, error) {
	prior, managed := target.Predecessor, target.Managed
	if prior.Target.Engine != backingchange.Postgres {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	if managed == (ManagedPostgresRecoveryCatalogTarget{}) {
		return canonicalBackingPredecessor(prior, volumeRoot)
	}
	if managed.validate() != nil || prior.Validate(volumeRoot) != nil ||
		prior != managed.predecessor(prior.ServingRevision, prior.AuthorizedVolumeDirectory) {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	encoded, err := json.Marshal(
		managedPostgresRecoveryCatalogWire{Installation: managed, ServingRevision: prior.ServingRevision,
			VolumeDirectory: prior.AuthorizedVolumeDirectory},
	)
	if err != nil || len(encoded) > maximumPostgresRecoveryCatalogTargetBytes {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	// This fixed-order typed encoding retains exact device and inode integers.
	// Readers require exact re-encoding and reject extra or duplicate members.
	return encoded, nil
}

func (managed ManagedPostgresRecoveryCatalogTarget) predecessor(
	revision int64,
	volumeDirectory string,
) backingchange.DirectPredecessor {
	topology := managed.Topology
	return backingchange.DirectPredecessor{Target: topology.Primary, HostID: topology.HostID, ServingRevision: revision,
		AppliedArtifactID: topology.PrimaryArtifactID, AppliedArtifactSHA256: topology.PrimaryArtifactSHA256,
		ConsumerNetworkID: topology.ConsumerNetwork.ID, AuthorizedVolumeDirectory: volumeDirectory}
}

func (managed ManagedPostgresRecoveryCatalogTarget) validate() error {
	topology, previous := managed.Topology, managed.Previous
	ref, err := topology.Reference(managed.InstallationReference.ID)
	if err != nil || ref != managed.InstallationReference || managed.InstallationRevision <= 0 ||
		managed.InstallationRevision < topology.OwnerHeadRevision {
		return invalidPostgresRecoveryCatalogTarget()
	}
	if digest, err := postgres16protocol.ParseDigest(managed.InstallationSHA256); err != nil ||
		digest == (postgres16protocol.Digest{}) {
		return invalidPostgresRecoveryCatalogTarget()
	}
	if previous != (backingchange.ManagedPostgresTopology{}) && (previous.Validate() != nil ||
		previous.HostID != topology.HostID || previous.ServiceID != topology.ServiceID || previous.Proxy != topology.Proxy ||
		previous.Primary.ProjectID != topology.Primary.ProjectID || previous.Primary.EnvironmentID != topology.Primary.EnvironmentID ||
		previous.Primary.ContainerID == topology.Primary.ContainerID || previous.UpstreamNetwork != topology.UpstreamNetwork ||
		previous.UpstreamSubnet != topology.UpstreamSubnet || previous.Route.Upstream != topology.SpareIP ||
		previous.SpareIP != topology.Route.Upstream || previous.Route.Generation+1 != topology.Route.Generation) {
		return invalidPostgresRecoveryCatalogTarget()
	}
	return nil
}

func (target PostgresRecoveryCatalogTarget) Validate(volumeRoot string) error {
	if target.Predecessor.Target.Engine != backingchange.Postgres || target.PriorReference.Validate() != nil {
		return invalidPostgresRecoveryCatalogTarget()
	}
	encoded, err := canonicalPostgresRecoveryCatalogTarget(target, volumeRoot)
	if err != nil || instanceRestoreArtifactReference(target.PriorReference.ID, encoded) != target.PriorReference {
		return invalidPostgresRecoveryCatalogTarget()
	}
	return nil
}

type PostgresRecoveryCatalogObservation struct {
	Target  PostgresRecoveryCatalogTarget
	Storage backingchange.PostgresStorageIdentity
	Catalog postgres16protocol.RecoveryCatalog
}

func (observation PostgresRecoveryCatalogObservation) Validate(wanted PostgresRecoveryCatalogTarget) error {
	if observation.Target != wanted || !observation.Storage.Valid() || observation.Catalog.Validate() != nil ||
		wanted.Managed != (ManagedPostgresRecoveryCatalogTarget{}) &&
			observation.Storage != wanted.Managed.Topology.PrimaryStorage ||
		observation.Catalog.Primary.PostmasterStartedAt.Before(
			wanted.Predecessor.Target.StartedAt.Add(-2*time.Second),
		) {
		return invalidPostgresRecoveryCatalogTarget()
	}
	return nil
}

func invalidPostgresRecoveryCatalogTarget() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL recovery catalog differs from its approved serving runtime")
}
