package backingservices

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const directPostgresReplicationEndpointKind = "postgres-direct-replication-endpoint"
const directPostgresObservationSkew = 2 * time.Second
const directPostgresObservationWindow = 30 * time.Second

type directPostgresReplicationEndpointWitness struct {
	TaskID       string                                         `json:"task_id"`
	WorkID       string                                         `json:"work_id"`
	Plan         workexecution.Input                            `json:"plan"`
	Original     backingchange.PostgresReplicationRuntimePin    `json:"original"`
	ReadRevision int64                                          `json:"read_revision"`
	VolumeRoot   string                                         `json:"volume_root"`
	Target       executionplan.PostgresRecoveryCatalogTarget    `json:"target"`
	Subnet       netip.Prefix                                   `json:"subnet"`
	Observed     executionplan.ManagedPostgresAdoptionPreflight `json:"observed"`
	RequestAt    time.Time                                      `json:"request_at"`
	ReceivedAt   time.Time                                      `json:"received_at"`
	Conditions   []keyvalue.Condition                           `json:"conditions"`
}

func DirectPostgresReplicationEndpointKey(workID string) string {
	return "/v1/records/postgres-direct-replication-endpoints/" + workID
}

// PrepareDirectPostgresReplicationEndpointPublication is used only with a
// protected Agent observation acquired before attaching the private bridge.
// The Work publisher must join these exact comparisons and immutable write
// with the new native Work and Task membership.
func (repository *Repository) PrepareDirectPostgresReplicationEndpointPublication(
	ctx context.Context,
	source PostgresReplicationWriterFenceSource,
	item workexecution.Item,
	selected executionplan.PostgresRecoveryCatalogTarget,
	observed executionplan.ManagedPostgresAdoptionPreflight,
	observationGuards []keyvalue.Condition,
	volumeRoot string,
	sentAt, receivedAt time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if !validDirectPostgresReplicationWork(item, source) || len(observationGuards) == 0 {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	captured, err := repository.ReadDirectPostgresReplicationEndpointCapture(ctx, source, volumeRoot)
	if err != nil {
		return zero, err
	}
	if captured.Target != selected {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	guards, err := keyvalue.MergeExactGuards(captured.Conditions, observationGuards)
	if err != nil {
		return zero, err
	}
	slices.SortFunc(guards, func(a, b keyvalue.Condition) int { return cmp.Compare(a.Key, b.Key) })
	record := directPostgresReplicationEndpointWitness{
		TaskID:       item.TaskID,
		WorkID:       item.ID,
		Plan:         source.WorkInput,
		Original:     source.Original,
		ReadRevision: source.Revision,
		VolumeRoot:   volumeRoot,
		Target:       captured.Target,
		Subnet:       captured.Subnet,
		Observed:     observed,
		RequestAt:    sentAt,
		ReceivedAt:   receivedAt,
		Conditions:   guards,
	}
	if err := record.validate(source); err != nil {
		return zero, err
	}
	if err := keyvalue.CheckExactConditions(ctx, repository.store, guards, source.Revision); err != nil {
		return zero, err
	}
	encoded, err := recordcodec.Encode(directPostgresReplicationEndpointKind, record)
	if err != nil {
		return zero, err
	}
	key := DirectPostgresReplicationEndpointKey(source.WorkID)
	return workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: encoded}}}, nil
}

func (witness directPostgresReplicationEndpointWitness) validate(source PostgresReplicationWriterFenceSource) error {
	selected, proof := witness.Target.Predecessor, witness.Observed
	if ids.Validate(ids.KindTask, source.TaskID) != nil || ids.Validate(ids.KindWorkItem, source.WorkID) != nil ||
		witness.TaskID != source.TaskID || witness.WorkID != source.WorkID || witness.Plan != source.WorkInput ||
		witness.Plan.Validate() != nil || witness.Original != source.Original || witness.ReadRevision <= 0 ||
		witness.ReadRevision > source.Revision || witness.Target.Validate(witness.VolumeRoot) != nil ||
		selected.Target != source.Original.Target || selected.HostID != source.HostID || selected.ServingRevision > witness.ReadRevision ||
		proof.Storage != source.Original.Storage || proof.Validate(witness.Target, witness.Subnet) != nil ||
		!recordcodec.IsCanonicalUTC(witness.RequestAt) || !recordcodec.IsCanonicalUTC(witness.ReceivedAt) ||
		witness.ReceivedAt.Before(
			witness.RequestAt,
		) || witness.ReceivedAt.Sub(witness.RequestAt) > directPostgresObservationWindow ||
		proof.ObservedAt.Before(witness.RequestAt.Add(-directPostgresObservationSkew)) ||
		proof.ObservedAt.After(witness.ReceivedAt.Add(directPostgresObservationSkew)) {
		return invalidPostgresReplicationWriterFenceSource()
	}
	if !slices.ContainsFunc(witness.Conditions, func(guard keyvalue.Condition) bool {
		return guard.Key == workqueue.ExecutorKey(proof.Actor) && guard.ModRevision > 0
	}) {
		return invalidPostgresReplicationWriterFenceSource()
	}
	previous := ""
	for _, condition := range witness.Conditions {
		if condition.Key <= previous || condition.Prefix || condition.ModRevision < 0 ||
			condition.ModRevision > witness.ReadRevision {
			return invalidPostgresReplicationWriterFenceSource()
		}
		previous = condition.Key
	}
	return nil
}

func (repository *Repository) readDirectPostgresReplicationEndpoint(
	ctx context.Context,
	source PostgresReplicationWriterFenceSource,
	owner BackupOwner,
	artifact *agentpb.ComposeArtifact,
	artifactSHA string,
	runtimeGuards []keyvalue.Condition,
) (backingchange.PostgresReplicationWriterFenceBinding, []keyvalue.Condition, error) {
	var zero backingchange.PostgresReplicationWriterFenceBinding
	if ids.Validate(ids.KindTask, source.TaskID) != nil || ids.Validate(ids.KindWorkItem, source.WorkID) != nil ||
		source.WorkInput.Validate() != nil {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	key, memberKey := DirectPostgresReplicationEndpointKey(
		source.WorkID,
	), workqueue.TaskItemKey(
		source.TaskID,
		source.WorkID,
	)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: source.Revision, Keys: []string{key, memberKey}},
	)
	if err != nil {
		return zero, nil, err
	}
	if read == nil || read.ReadRevision != source.Revision || len(read.Values) != 2 {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	defer keyvalue.ClearValues(read.Values)
	row, member := read.Values[0], read.Values[1]
	if row == nil || member == nil || row.Key != key || member.Key != memberKey || row.Version != 1 ||
		member.Version != 1 ||
		row.ModRevision <= 0 ||
		row.ModRevision > read.ReadRevision ||
		member.ModRevision != row.ModRevision {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	memberOwner, err := recordcodec.Decode[workqueue.ClaimOwner](member.Value, "execution_owner")
	if err != nil || memberOwner != (workqueue.ClaimOwner{TaskID: source.TaskID, WorkItemID: source.WorkID}) {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	witness, err := recordcodec.Decode[directPostgresReplicationEndpointWitness](
		row.Value,
		directPostgresReplicationEndpointKind,
	)
	if err != nil || witness.validate(source) != nil || witness.ReadRevision >= row.ModRevision {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	if err := validateDirectPostgresReplicationEndpointEvidence(source, owner, artifact, artifactSHA, runtimeGuards, witness); err != nil {
		return zero, nil, err
	}
	if err := keyvalue.CheckExactConditions(ctx, repository.store, witness.Conditions, source.Revision); err != nil {
		return zero, nil, err
	}
	digest := sha256.Sum256(append([]byte("groundplane/postgres-direct-replication-endpoint/v1\x00"), row.Value...))
	authority := workexecution.Input{ID: witness.Target.PriorReference.ID, SHA256: hex.EncodeToString(digest[:])}
	proof := witness.Observed
	binding, err := postgresReplicationWriterFenceBinding(backingchange.Direct, owner.BackingNetworkID,
		proof.ConsumerDockerID, proof.ConsumerEndpointID, proof.ConsumerIP, authority)
	if err != nil {
		return zero, nil, err
	}
	guards := append(witness.Conditions, keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
		keyvalue.Condition{Key: memberKey, ModRevision: member.ModRevision})
	return binding, guards, nil
}

func validateDirectPostgresReplicationEndpointEvidence(source PostgresReplicationWriterFenceSource, owner BackupOwner,
	artifact *agentpb.ComposeArtifact, artifactSHA string, runtimeGuards []keyvalue.Condition,
	witness directPostgresReplicationEndpointWitness,
) error {
	selected := witness.Target.Predecessor
	if selected.AppliedArtifactID != artifact.GetArtifactId() || selected.AppliedArtifactSHA256 != artifactSHA ||
		selected.AuthorizedVolumeDirectory != owner.Environment.VolumeDir || selected.ConsumerNetworkID != owner.BackingNetworkID ||
		executionplan.ValidateDirectBackingStorage(source.Original.Target, artifact, owner.BackingNetworkID) != nil ||
		!slices.Contains(
			runtimeGuards,
			keyvalue.Condition{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID),
				ModRevision: selected.ServingRevision},
		) ||
		!slices.Contains(witness.Conditions, keyvalue.Condition{Key: ManagedPostgresInstallationKey(owner.ProjectID)}) {
		return invalidPostgresReplicationWriterFenceSource()
	}
	for _, group := range [][]keyvalue.Condition{owner.Conditions, runtimeGuards} {
		for _, required := range group {
			if !slices.Contains(witness.Conditions, required) {
				return invalidPostgresReplicationWriterFenceSource()
			}
		}
	}
	return nil
}
