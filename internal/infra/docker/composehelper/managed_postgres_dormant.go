package composehelper

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresDormantAction string

const (
	ManagedPostgresConsumerBridge ManagedPostgresDormantAction = "consumer_bridge"
	ManagedPostgresUpstreamBridge ManagedPostgresDormantAction = "upstream_bridge"
	ManagedPostgresDataVolume     ManagedPostgresDormantAction = "data_volume"
	ManagedPostgresSocketVolume   ManagedPostgresDormantAction = "socket_volume"
	ManagedPostgresPrimaryCreate  ManagedPostgresDormantAction = "primary_create"
	ManagedPostgresProxyCreate    ManagedPostgresDormantAction = "proxy_create"
)

type ManagedPostgresDormantEffect struct {
	AttemptID string
	Input     workexecution.Input
	Action    ManagedPostgresDormantAction
	TargetID  string
}

type ManagedPostgresDormantGrant struct {
	Revision   int64
	ReplayOnly bool
	RecordedID string
	RecordedAt time.Time
}

// AdmitManagedPostgresDormantEffect durably admits one exact host write under
// the current native Work claims. An acknowledged admission must return
// ReplayOnly on every subsequent request, even with no recorded readback.
type AdmitManagedPostgresDormantEffect func(context.Context, ManagedPostgresDormantEffect) (ManagedPostgresDormantGrant, error)

type ManagedPostgresDormantEffectObservation struct {
	Effect     ManagedPostgresDormantEffect
	Revision   int64
	DockerID   string
	ObservedAt time.Time
}

// RecordManagedPostgresDormantEffect stores the exact readback before another
// effect can be admitted. Repeating the same observation must be idempotent.
type RecordManagedPostgresDormantEffect func(context.Context, ManagedPostgresDormantEffectObservation) error

type ManagedPostgresDormantPreparation struct {
	Input             workexecution.Input
	PrimaryContainer  string
	ProxyContainer    string
	ConsumerNetwork   string
	UpstreamNetwork   string
	PrimaryStorage    backingchange.PostgresStorageIdentity
	PrimaryConfigHash [sha256.Size]byte
	ProxyConfigHash   [sha256.Size]byte
	Effects           []ManagedPostgresDormantEffectObservation
	ObservedAt        time.Time
}

type managedPostgresDormantSpec struct {
	plan     backingprovision.ManagedPostgresProvision
	artifact *agentpb.ComposeArtifact
	file     *agentpb.MaterializeFile
	primary  *agentpb.ComposeService
	proxy    *agentpb.ComposeService
	data     *agentpb.ComposeVolume
	socket   *postgres16protocol.SocketVolume
	tools    string
	consumer ensuredNetwork
	upstream ensuredNetwork
}

// PrepareManagedPostgresDormant creates the two captured bridges, tool socket
// and managed data volumes, and the two exact unstarted containers. The
// authenticated installer must already have staged the data directory and
// bootstrap file. It must retain the native claims through readback.
func PrepareManagedPostgresDormant(
	ctx context.Context,
	taskRunner runner.Runner,
	volumeRoot string,
	attempt workexecution.Attempt,
	identity workexecution.Identity,
	wire []byte,
	admit AdmitManagedPostgresDormantEffect,
	record RecordManagedPostgresDormantEffect,
) (ManagedPostgresDormantPreparation, error) {
	var zero ManagedPostgresDormantPreparation
	if ctx == nil || taskRunner == nil || admit == nil || record == nil {
		return zero, invalidManagedPostgresDormant()
	}
	plan, err := backingprovision.OpenManagedPostgresProvision(attempt, identity, wire)
	if err != nil {
		return zero, err
	}
	now := time.Now().UTC()
	if plan.VolumeRoot != volumeRoot || now.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresDormant()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	spec, err := openManagedPostgresDormantSpec(plan)
	if err != nil {
		return zero, err
	}
	local := postgresRollbackAgentRunner{Runner: taskRunner}
	return prepareManagedPostgresDormant(ctx, local, attempt, spec, admit, record, readManagedPostgresPreparedFiles)
}

type managedPostgresPreparedFiles func(managedPostgresDormantSpec) (backingchange.PostgresStorageIdentity, error)

func prepareManagedPostgresDormant(ctx context.Context, taskRunner runner.Runner, attempt workexecution.Attempt,
	spec managedPostgresDormantSpec, admit AdmitManagedPostgresDormantEffect, record RecordManagedPostgresDormantEffect,
	readFiles managedPostgresPreparedFiles,
) (ManagedPostgresDormantPreparation, error) {
	var zero ManagedPostgresDormantPreparation
	storage, err := readFiles(spec)
	if err != nil {
		return zero, err
	}
	if !storage.Valid() {
		return zero, invalidManagedPostgresDormant()
	}
	for _, workload := range []*agentpb.ComposeService{spec.primary, spec.proxy} {
		if err := verifyDormantDatabaseImage(ctx, taskRunner, workload.ImageReference, spec.localImageID(workload)); err != nil {
			return zero, err
		}
	}
	primaryHash, err := dormantDatabaseConfigHash(ctx, taskRunner, spec.artifact, spec.primary.ComposeName)
	if err != nil {
		return zero, err
	}
	proxyHash, err := dormantDatabaseConfigHash(ctx, taskRunner, spec.artifact, spec.proxy.ComposeName)
	if err != nil {
		return zero, err
	}
	start := *attempt.StartedAt
	type element struct {
		action ManagedPostgresDormantAction
		target string
		probe  func(context.Context) (string, error)
		create func(context.Context) (string, error)
	}
	networkStep := func(action ManagedPostgresDormantAction, id string, network ensuredNetwork) element {
		return element{action: action, target: id,
			probe: func(ctx context.Context) (string, error) {
				return inspectDormantManagedBridge(ctx, taskRunner, network, start)
			},
			create: func(ctx context.Context) (string, error) {
				return createDormantManagedBridge(ctx, taskRunner, network)
			}}
	}
	steps := []element{
		networkStep(ManagedPostgresConsumerBridge, spec.plan.ConsumerID, spec.consumer),
		networkStep(ManagedPostgresUpstreamBridge, spec.plan.UpstreamID, spec.upstream),
		{action: ManagedPostgresDataVolume, target: spec.data.VolumeId,
			probe: func(ctx context.Context) (string, error) {
				return inspectDormantManagedDataVolume(ctx, taskRunner, spec)
			},
			create: func(ctx context.Context) (string, error) {
				failure, err := ensureManagedComposeVolumes(ctx, taskRunner, spec.artifact)
				if err != nil {
					return "", err
				}
				if failure != nil {
					return "", invalidManagedPostgresDormant()
				}
				return spec.data.DockerName, nil
			}},
		{action: ManagedPostgresSocketVolume, target: spec.plan.PrimaryID,
			probe: func(ctx context.Context) (string, error) {
				present, err := inspectPostgresSocketVolume(ctx, taskRunner, *spec.socket)
				if err != nil || !present {
					return "", err
				}
				return spec.socket.DockerName(), nil
			},
			create: func(ctx context.Context) (string, error) {
				return spec.socket.DockerName(), ensurePostgresSocketVolume(ctx, taskRunner, spec.socket, true)
			}},
	}
	networks := make(map[string]string, 2)
	for _, workload := range []struct {
		action  ManagedPostgresDormantAction
		service *agentpb.ComposeService
		hash    [sha256.Size]byte
	}{
		{ManagedPostgresPrimaryCreate, spec.primary, primaryHash},
		{ManagedPostgresProxyCreate, spec.proxy, proxyHash},
	} {
		steps = append(steps, element{action: workload.action, target: workload.service.ServiceId,
			probe: func(ctx context.Context) (string, error) {
				return inspectDormantManagedContainer(
					ctx,
					taskRunner,
					spec,
					workload.service,
					workload.hash,
					start,
					networks,
				)
			},
			create: func(ctx context.Context) (string, error) {
				result, err := runEntryCompose(
					ctx,
					taskRunner,
					spec.artifact,
					"up",
					"--no-start",
					"--no-deps",
					"--no-recreate",
					"--no-build",
					"--pull",
					"never",
					"--",
					workload.service.ComposeName,
				)
				clear(result.Stdout)
				if err != nil || workload.service != spec.proxy {
					return "", err
				}
				proxy, err := inspectManagedProvisionContainer(ctx, taskRunner, spec, spec.proxy, workload.hash, start)
				if err != nil {
					return "", err
				}
				if !spec.hasInactiveProvisionAttachments(proxy, false, networks) {
					return "", invalidManagedPostgresDormant()
				}
				return proxy.ID, prepareManagedPostgresProxyConfig(ctx, proxy, spec.plan.Route)
			}})
	}
	// Refuse any foreign resources up front even if their corresponding host
	// step is later in the phase.
	if err := inspectManagedPostgresDormantProject(ctx, taskRunner, spec); err != nil {
		return zero, err
	}
	for _, step := range steps {
		id, err := step.probe(ctx)
		if err != nil {
			return zero, err
		}
		switch step.action {
		case ManagedPostgresConsumerBridge:
			networks[spec.consumer.Name] = id
		case ManagedPostgresUpstreamBridge:
			networks[spec.upstream.Name] = id
		}
	}
	observed := make([]ManagedPostgresDormantEffectObservation, 0, len(steps))
	physical := make(map[ManagedPostgresDormantAction]string, len(steps))
	for index, step := range steps {
		effect := ManagedPostgresDormantEffect{
			AttemptID: attempt.ID,
			Input:     attempt.Input,
			Action:    step.action,
			TargetID:  step.target,
		}
		create := step.create
		if step.action == ManagedPostgresPrimaryCreate || step.action == ManagedPostgresProxyCreate {
			create = func(ctx context.Context) (string, error) {
				// Compose may implicitly provision missing backing resources.
				// Recheck the admitted identities immediately before its call.
				for _, earlier := range steps[:index] {
					id, err := earlier.probe(ctx)
					if err != nil || id == "" || id != physical[earlier.action] {
						return "", errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
					}
				}
				return step.create(ctx)
			}
		}
		receipt, err := runManagedPostgresDormantEffect(ctx, effect, admit, record, step.probe, create)
		if err != nil {
			return zero, err
		}
		observed = append(observed, receipt)
		physical[step.action] = receipt.DockerID
		switch step.action {
		case ManagedPostgresConsumerBridge:
			networks[spec.consumer.Name] = receipt.DockerID
		case ManagedPostgresUpstreamBridge:
			networks[spec.upstream.Name] = receipt.DockerID
		}
	}
	for index, step := range steps {
		id, err := step.probe(ctx)
		if err != nil || id != observed[index].DockerID {
			return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
		}
	}
	if err := inspectManagedPostgresDormantProject(ctx, taskRunner, spec); err != nil {
		return zero, err
	}
	after, err := readFiles(spec)
	if err != nil || storage != after || ctx.Err() != nil ||
		physical[ManagedPostgresConsumerBridge] == physical[ManagedPostgresUpstreamBridge] ||
		physical[ManagedPostgresPrimaryCreate] == physical[ManagedPostgresProxyCreate] {
		return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err, ctx.Err())
	}
	return ManagedPostgresDormantPreparation{
		Input: attempt.Input, PrimaryContainer: physical[ManagedPostgresPrimaryCreate], ProxyContainer: physical[ManagedPostgresProxyCreate],
		ConsumerNetwork: physical[ManagedPostgresConsumerBridge], UpstreamNetwork: physical[ManagedPostgresUpstreamBridge], PrimaryStorage: storage,
		PrimaryConfigHash: primaryHash, ProxyConfigHash: proxyHash, Effects: observed, ObservedAt: time.Now().UTC(),
	}, nil
}

func (spec managedPostgresDormantSpec) localImageID(service *agentpb.ComposeService) string {
	if service.GetServiceId() == spec.plan.PrimaryID {
		return spec.plan.PrimaryImageID
	}
	return spec.plan.ProxyImageID
}

func runManagedPostgresDormantEffect(
	ctx context.Context,
	effect ManagedPostgresDormantEffect,
	admit AdmitManagedPostgresDormantEffect,
	record RecordManagedPostgresDormantEffect,
	probe func(context.Context) (string, error),
	create func(context.Context) (string, error),
) (ManagedPostgresDormantEffectObservation, error) {
	var zero ManagedPostgresDormantEffectObservation
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	grant, err := admit(ctx, effect)
	if err != nil {
		return zero, err
	}
	if grant.Revision <= 0 || !grant.ReplayOnly && grant.RecordedID != "" ||
		(grant.RecordedID == "") != grant.RecordedAt.IsZero() || grant.RecordedAt.After(time.Now()) {
		return zero, invalidManagedPostgresDormant()
	}
	id, err := probe(ctx)
	if err != nil {
		return zero, err
	}
	if grant.ReplayOnly {
		if id == "" || grant.RecordedID != "" && grant.RecordedID != id {
			return zero, invalidManagedPostgresDormant()
		}
	} else {
		if id != "" {
			return zero, invalidManagedPostgresDormant()
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		created, err := create(ctx)
		if err != nil {
			return zero, err
		}
		id, err = probe(ctx)
		if err != nil || id == "" || created != "" && created != id {
			return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	at := grant.RecordedAt
	if at.IsZero() {
		at = time.Now().UTC()
	}
	receipt := ManagedPostgresDormantEffectObservation{
		Effect:     effect,
		Revision:   grant.Revision,
		DockerID:   id,
		ObservedAt: at.UTC(),
	}
	if err := record(ctx, receipt); err != nil {
		return zero, err
	}
	return receipt, nil
}

func openManagedPostgresDormantSpec(
	plan backingprovision.ManagedPostgresProvision,
) (managedPostgresDormantSpec, error) {
	var zero managedPostgresDormantSpec
	artifact, err := executionplan.OpenNativePredecessorArtifact(plan.EnvironmentID, plan.Compose)
	if err != nil || len(artifact.GetVolumes()) != 1 {
		return zero, invalidManagedPostgresDormant()
	}
	var file agentpb.MaterializeFile
	if proto.Unmarshal(plan.Environment, &file) != nil {
		return zero, invalidManagedPostgresDormant()
	}
	spec := managedPostgresDormantSpec{plan: plan, artifact: artifact, file: &file, data: artifact.Volumes[0]}
	for _, service := range artifact.Services {
		switch service.ServiceId {
		case plan.PrimaryID:
			spec.primary = service
		case plan.ProxyID:
			spec.proxy = service
		}
	}
	if spec.primary == nil || spec.proxy == nil {
		return zero, invalidManagedPostgresDormant()
	}
	spec.socket, err = postgres16protocol.SelectSocketVolume(artifact, spec.primary)
	if err != nil || spec.socket == nil {
		return zero, invalidManagedPostgresDormant()
	}
	spec.tools, err = postgres16protocol.ToolsDirectory(spec.primary.PostgresToolsImage)
	if err != nil {
		return zero, err
	}
	spec.consumer, err = selectedEnsuredNetwork(artifact, &agentpb.ManagedNetworkEnsure{NetworkId: plan.ConsumerID})
	if err != nil {
		return zero, err
	}
	spec.upstream, err = selectedEnsuredNetwork(artifact, &agentpb.ManagedNetworkEnsure{NetworkId: plan.UpstreamID})
	if err != nil {
		return zero, err
	}
	return spec, nil
}

func invalidManagedPostgresDormant() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its exact prepared files, bridge ownership and unstarted runtime",
	)
}
