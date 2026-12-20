package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const managedPostgresAdoptionPublicationKind = "backing-managed-postgres-adoption-publication"

type managedPostgresAdoptionPublication struct {
	Terminal      workexecution.Attempt                                       `json:"terminal"`
	Proof         environmentprojection.BackingManagedPostgresAdoptionRuntime `json:"proof"`
	ProxyArtifact []byte                                                      `json:"proxy_artifact"`
	EnvoySHA256   string                                                      `json:"envoy_sha256"`
}

func ManagedPostgresAdoptionPublicationKey(workID string) string {
	return ManagedPostgresAdoptionWorkKey(workID) + "/publication"
}

func (repository *Repository) prepareManagedPostgresAdoptionRecords(ctx context.Context,
	basis managedAdoptionFenceBasis, terminal workexecution.Attempt, observed ManagedPostgresAdoptionCompletion,
	compiled ManagedPostgresAdoptionPublication,
) (workqueue.Change, error) {
	var zero workqueue.Change
	projection, topology := compiled.Projection, observed.Topology
	target := basis.Reservation.prior.Predecessor.Target
	if projection.BackingRuntime != nil || projection.ManagedPostgresProvision != nil ||
		projection.RevisionID != terminal.TaskID || projection.EnvironmentID != target.EnvironmentID ||
		projection.RenderGeneration != topology.RenderGeneration || len(projection.DesiredServices) != 1 ||
		projection.DesiredServices[0].Desired.ID != topology.ServiceID ||
		projection.DesiredServices[0].Desired.Restart != topology.Primary.RestartPolicy.Name ||
		projection.DesiredServices[0].BackingNetworkID != topology.ConsumerNetwork.ID ||
		!slices.ContainsFunc(projection.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == topology.Primary.DataVolumeID && volume.Key == topology.Primary.DataVolumeKey
		}) ||
		!validManagedAdoptionProxyArtifact(topology, observed.ProxyArtifact, compiled.ProxyArtifact) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	revision := basis.View.Work.ReadRevision
	previous, found, err := blueprints.ReadCurrentProjection(ctx, repository.store, target.EnvironmentID, revision)
	if err != nil {
		return zero, err
	}
	if !found || previous.Revision != topology.OwnerHeadRevision ||
		previous.Record.RenderGeneration != target.RenderGeneration ||
		previous.Record.RevisionID == terminal.TaskID ||
		previous.Record.ManagedPostgresProvision != nil {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	runtimeKey := backingpostgresruntime.Key(target.EnvironmentID, target.ServiceID)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(target.EnvironmentID)
	catalogKey := backingpostgresrelease.Key(target.EnvironmentID, target.ServiceID)
	installationKey, witnessKey := ManagedPostgresInstallationKey(
		target.ProjectID,
	), ManagedPostgresAdoptionPublicationKey(
		terminal.WorkItemID,
	)
	rows, err := readManagedAdoptionFenceRows(
		ctx,
		repository,
		revision,
		runtimeKey,
		appliedKey,
		catalogKey,
		installationKey,
		witnessKey,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[1] == nil || rows[2] == nil || rows[3] != nil || rows[4] != nil ||
		rows[0].ModRevision != basis.Reservation.prior.Predecessor.ServingRevision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	var priorVolumes []environmentprojection.OwnedIdentity
	var ownershipGuards []keyvalue.Condition
	if len(previous.Record.Volumes) > 1 || len(projection.Volumes) > 1 {
		priorVolumes, ownershipGuards, err = repository.requireManagedAdoptionVolumeOwnership(ctx, revision, previous,
			projection, topology, basis.Reservation.prior.Predecessor, rows[0], rows[1])
		if err != nil {
			return zero, err
		}
	}
	if err := validateManagedAdoptionDesired(previous.Record, projection, topology.OwnerHeadRevision, compiled.Desired, priorVolumes); err != nil {
		return zero, err
	}
	release, err := backingpostgresrelease.Decode(rows[2].Value)
	if err != nil || release.EnvironmentID != target.EnvironmentID || release.ServiceID != target.ServiceID ||
		release.Release.DatabaseImage != projection.DesiredServices[0].Desired.Image {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	projection.BackingRuntime, err = environmentprojection.NewBackingManagedPostgresAdoptionReceipt(
		projection.ComposeArtifact,
		managedPromotionSHA(
			rows[2].Value,
		),
		terminal,
		*basis.View.Checkpoint.Record,
		observed.BackingManagedPostgresAdoptionRuntime,
	)
	if err != nil {
		return zero, err
	}
	current, err := backingpostgresruntime.FromManagedAdoption(projection)
	if err != nil || current.ToolsImage != release.Release.Image {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	defer clear(current.Artifact)
	installation := ManagedPostgresInstallation{
		InstalledBy:    terminal,
		Topology:       topology,
		AdoptionTaskID: terminal.TaskID,
	}
	witness := managedPostgresAdoptionPublication{Terminal: terminal, Proof: *projection.BackingRuntime.ManagedAdoption,
		ProxyArtifact: compiled.ProxyArtifact, EnvoySHA256: managedPromotionSHA(observed.EnvoyReadback)}
	mutations, err := encodeManagedAdoptionPublications(current, projection, installation, witness,
		[4]string{runtimeKey, appliedKey, installationKey, witnessKey})
	if err != nil {
		return zero, err
	}
	guards := []keyvalue.Condition{{Key: runtimeKey, ModRevision: rows[0].ModRevision},
		{Key: appliedKey, ModRevision: rows[1].ModRevision}, {Key: catalogKey, ModRevision: rows[2].ModRevision},
		{Key: installationKey}, {Key: witnessKey}, basis.Reservation.guard}
	guards = append(guards, ownershipGuards...)
	mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: basis.Reservation.guard.Key})
	return workqueue.Change{Conditions: guards, Mutations: mutations}, nil
}

func encodeManagedAdoptionPublications(
	current backingpostgresruntime.Record,
	projection environmentprojection.EnvironmentComposeProjection,
	installation ManagedPostgresInstallation,
	witness managedPostgresAdoptionPublication,
	keys [4]string,
) ([]keyvalue.Mutation, error) {
	var values [4][]byte
	keep := false
	defer func() {
		if !keep {
			for _, value := range values {
				clear(value)
			}
		}
	}()
	var err error
	if values[0], err = backingpostgresruntime.Encode(current); err != nil {
		return nil, err
	}
	if values[1], err = environmentprojection.EncodeEnvironmentComposeProjectionStorage(projection); err != nil {
		return nil, err
	}
	if values[2], err = recordcodec.Encode(managedPostgresInstallKind, installation); err != nil {
		return nil, err
	}
	if values[3], err = recordcodec.Encode(managedPostgresAdoptionPublicationKind, witness); err != nil {
		return nil, err
	}
	mutations := make([]keyvalue.Mutation, len(keys))
	for i, key := range keys {
		mutations[i] = keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: values[i]}
	}
	keep = true
	return mutations, nil
}

func validManagedAdoptionProxyArtifact(
	topology backingchange.ManagedPostgresTopology,
	ref workexecution.Input,
	encoded []byte,
) bool {
	if len(encoded) == 0 || len(encoded) > executionplan.MaximumPlanBytes {
		return false
	}
	artifact := &agentpb.ComposeArtifact{}
	digest := sha256.Sum256(encoded)
	if hex.EncodeToString(digest[:]) != ref.SHA256 || proto.Unmarshal(encoded, artifact) != nil ||
		artifact.GetArtifactId() != ref.ID || artifact.GetOwnerId() != topology.Primary.EnvironmentID ||
		len(artifact.GetServices()) != 1 || len(artifact.GetVolumes()) != 0 ||
		executionplan.ValidateCapturedArtifact(
			topology.Proxy.AppliedPlanID,
			topology.RenderGeneration,
			artifact,
		) != nil {
		return false
	}
	workload := artifact.GetServices()[0]
	canonical, marshalErr := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	defer clear(canonical)
	return marshalErr == nil && bytes.Equal(canonical, encoded) &&
		workload.GetServiceId() == topology.Proxy.ServiceID &&
		workload.GetComposeName() == topology.Proxy.ComposeName &&
		workload.GetImageReference() == topology.Proxy.ImageID &&
		workload.GetExpectedReplicas() == 1 &&
		workload.GetRole() == agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_STABLE_PROXY &&
		workload.GetProxyImplementation() == agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_ENVOY &&
		hex.EncodeToString(workload.GetProxyConfigSha256()) == topology.ConfigSHA256
}

func validateManagedAdoptionDesired(
	previous, compiled environmentprojection.EnvironmentComposeProjection,
	baseline int64,
	desired workqueue.Change,
	priorVolumes []environmentprojection.OwnedIdentity,
) error {
	selected := previous
	selected.RevisionID, selected.RenderGeneration, selected.ComposeArtifact = compiled.RevisionID, compiled.RenderGeneration, compiled.ComposeArtifact
	expected, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(selected)
	if err != nil {
		return err
	}
	defer clear(expected)
	actual, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		return err
	}
	defer clear(actual)
	headKey := blueprints.EnvironmentBlueprintHeadKey(compiled.EnvironmentID)
	if !bytes.Equal(expected, actual) ||
		!slices.Contains(desired.Conditions, keyvalue.Condition{Key: headKey, ModRevision: baseline}) {
		return invalidManagedPostgresAdoptionWork()
	}
	values := make(map[string][]byte, len(desired.Mutations))
	for _, mutation := range desired.Mutations {
		if _, present := values[mutation.Key]; present || mutation.Type != keyvalue.MutationPut || mutation.Prefix {
			return invalidManagedPostgresAdoptionWork()
		}
		values[mutation.Key] = mutation.Value
	}
	rootKey := blueprints.EnvironmentBlueprintRootKey(compiled.EnvironmentID, compiled.RevisionID)
	effectiveKey := blueprints.EnvironmentBlueprintEffectiveProjectionKey(compiled.EnvironmentID, compiled.RevisionID)
	descriptorKey := blueprints.EnvironmentBlueprintDescriptorKeyByID(strings.TrimPrefix(compiled.RevisionID, "task_"))
	ownedKey := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(compiled.EnvironmentID, compiled.RevisionID)
	head, err := idempotency.DecodeTaskReference(values[headKey])
	seal, sealErr := blueprints.DecodeEnvironmentBlueprintSeal(values[rootKey])
	descriptor, descriptorErr := blueprints.DecodeEnvironmentBlueprintStageDescriptor(values[descriptorKey])
	dependency, _, dependencyErr := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	owned, ownedErr := environmentprojection.DecodeEnvironmentOwnedIdentities(values[ownedKey])
	if err != nil || sealErr != nil || descriptorErr != nil || dependencyErr != nil || ownedErr != nil ||
		head != compiled.RevisionID || !bytes.Equal(values[effectiveKey], expected) ||
		seal.EnvironmentID != compiled.EnvironmentID || seal.RevisionID != compiled.RevisionID ||
		seal.RenderGeneration != compiled.RenderGeneration || seal.BaselineHeadRevision != baseline || seal.DependencyDigest != dependency ||
		descriptor.State != blueprints.EnvironmentBlueprintStagePublished || blueprints.EnvironmentBlueprintSealFromDescriptor(descriptor) != seal ||
		owned.EnvironmentID != compiled.EnvironmentID || owned.RevisionID != compiled.RevisionID || owned.RenderGeneration != compiled.RenderGeneration ||
		len(owned.Volumes) != len(compiled.Volumes) ||
		(len(priorVolumes) > 0 && !slices.Equal(priorVolumes, owned.Volumes)) {
		return invalidManagedPostgresAdoptionWork()
	}
	for _, volume := range compiled.Volumes {
		if !slices.ContainsFunc(owned.Volumes, func(identity environmentprojection.OwnedIdentity) bool {
			return identity.ID == volume.ID && identity.Name == volume.Key &&
				(len(priorVolumes) == 0 || identity.Slug == volume.Slug)
		}) {
			return invalidManagedPostgresAdoptionWork()
		}
	}
	return verifyManagedAdoptionDesiredChunks(compiled, descriptor, values)
}

func verifyManagedAdoptionDesiredChunks(compiled environmentprojection.EnvironmentComposeProjection,
	descriptor blueprints.EnvironmentBlueprintStageDescriptor, values map[string][]byte,
) error {
	keys := blueprints.EnvironmentBlueprintChunkKeys(descriptor)
	if len(values) != len(keys)+5 {
		return invalidManagedPostgresAdoptionWork()
	}
	chunks := make([]*keyvalue.KeyValue, len(keys))
	for i, key := range keys {
		chunks[i] = &keyvalue.KeyValue{Key: key, Value: values[key]}
	}
	if err := blueprints.VerifyEnvironmentBlueprintChunks(descriptor, chunks); err != nil {
		return err
	}
	var raw []byte
	defer func() { clear(raw) }()
	for _, value := range chunks[descriptor.AuditChunks:] {
		chunk, err := blueprints.DecodeEnvironmentBlueprintChunk(value.Value)
		if err != nil {
			return err
		}
		raw = append(raw, chunk.Data...)
		clear(chunk.Data)
	}
	desired, err := environmentprojection.DecodeEnvironmentDesiredInputStorage(raw)
	if err != nil || desired.EnvironmentID != compiled.EnvironmentID || desired.RevisionID != compiled.RevisionID ||
		desired.RenderGeneration != compiled.RenderGeneration || !bytes.Equal(desired.Input.NormalizedCompose, compiled.NormalizedCompose) {
		return invalidManagedPostgresAdoptionWork()
	}
	return nil
}
