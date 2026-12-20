package backingchange

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) prepareMySQLInstanceTaskFinish(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs, inputGuard keyvalue.Condition,
) (workqueue.Change, error) {
	view, plan, progress := loaded.view, loaded.state.Plan, loaded.state.Cutover
	revision, terminal := view.Work.ReadRevision, view.Attempt
	if progress.Pending != nil || len(progress.Receipts) != 6 ||
		terminal.Attempt.Result == nil || loaded.stateRevision >= terminal.Revision {
		return workqueue.Change{}, invalidMySQLInstanceFinish()
	}
	if *terminal.Attempt.Result != progress.Receipts[5].Proof {
		return workqueue.Change{}, invalidMySQLInstanceFinish()
	}
	// Once native Work is terminal, live executor and active runtime selectors
	// can change. Reopen only the immutable witnesses committed by that Work.
	witness, err := repository.readMySQLTerminalServing(ctx, ref, revision, loaded.stateRevision, loaded.state, inputs)
	if err != nil {
		return workqueue.Change{}, err
	}
	keys := []string{
		mysqlServingPublicationKey(ref.WorkID),
		blueprints.EnvironmentBlueprintRootKey(plan.Environment, ref.TaskID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(plan.Environment, ref.TaskID),
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil || runtime.GetMysqlRestoreTool() == nil {
		return workqueue.Change{}, invalidMySQLInstanceFinish()
	}
	publication, err := validateMySQLInstanceFinishPublication(ref, loaded, inputs, runtime, keys, values)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards := append(witness.Conditions, publication...)
	guards, err = keyvalue.MergeExactGuards(loaded.guards(ref), append(guards, inputGuard))
	return workqueue.Change{Conditions: guards}, err
}

type mysqlTerminalServingEvidence struct {
	Endpoint         storedMySQLDirectEndpoint
	EndpointRevision int64
	Report           MySQLVerifyServingRequest
	Witness          storedMySQLVerifyServing
	AccessGuard      keyvalue.Condition
	Conditions       []keyvalue.Condition
}

// Work retention may run after an attempt batch removed the native Attempt
// row. These immutable receipts are owned by the Work and remain until its
// final collection.
func (repository *Repository) readMySQLTerminalServing(
	ctx context.Context,
	ref AttemptRef,
	revision, stateRevision int64,
	state storedState,
	inputs InstanceInputs,
) (mysqlTerminalServingEvidence, error) {
	var zero mysqlTerminalServingEvidence
	plan, progress := state.Plan, state.Cutover
	if progress.Pending != nil || len(progress.Receipts) != 6 {
		return zero, invalidMySQLInstanceFinish()
	}
	endpoint, serving := progress.Receipts[4], progress.Receipts[5]
	if !matchesMySQLVerifyServingEffect(serving.Effect, endpoint) {
		return zero, invalidMySQLInstanceFinish()
	}
	servingWitness, servingRev, servingGuards, err := readMySQLCommittedReceipt[storedMySQLVerifyServing](
		ctx,
		repository,
		ref,
		revision,
		serving,
		mysqlVerifyServingKey(ref.WorkID),
		mysqlVerifyServingKind,
	)
	if err != nil {
		return zero, err
	}
	endpointWitness, endpointRev, endpointGuards, err := readMySQLCommittedReceipt[storedMySQLDirectEndpoint](
		ctx,
		repository,
		ref,
		revision,
		endpoint,
		mysqlDirectEndpointKey(ref.WorkID),
		mysqlDirectEndpointKind,
	)
	if err != nil {
		return zero, err
	}
	report, endpointReport := servingWitness.Request, endpointWitness.Request
	if AttemptRef(servingWitness.Attempt) != ref || servingRev != stateRevision || endpointWitness.Attempt != ref ||
		endpointWitness.StartedProof != progress.Receipts[3].Proof || endpointReport.Grant != endpoint.Effect ||
		endpointReport.GrantRevision != endpointGuards[2].ModRevision || report.Grant != serving.Effect ||
		report.GrantRevision != servingGuards[2].ModRevision || report.GrantRevision <= endpointRev ||
		plan.RestoreArtifact == nil || report.Source != *plan.RestoreArtifact || report.Consumers != plan.Consumers ||
		report.ServerUUID != endpointReport.Started.Started.Prepared.Storage.ServerUUID ||
		mysql84protocol.ValidateObservedServerVersion(
			report.ServerVersion,
		) != nil || report.ObservedAt.Before(endpointReport.ObservedAt) {
		return zero, invalidMySQLInstanceFinish()
	}
	var lease int64
	if servingWitness.Recovery != "" {
		recovered, scope, err := environmentprojection.DecodeBackingMySQLRestoreRecovery(servingWitness)
		if err != nil || scope.EndpointRevision != endpointRev || scope.LeaseRevision >= servingRev {
			return zero, invalidMySQLInstanceFinish()
		}
		endpointWire := recovered.GetRecovered().GetEndpoint()
		sealed, err := executionplan.DecodeMySQLDirectEndpointAck(endpointWire.GetAck(), endpointWire.GetReport())
		if err != nil || sealed != endpoint {
			return zero, invalidMySQLInstanceFinish()
		}
		lease = scope.LeaseRevision
	}
	accessGuard, err := repository.readMySQLTerminalServingAccessForLease(ctx, ref, revision, endpointRev, servingRev,
		report, endpointReport.ObservedAt, inputs, lease)
	if err != nil {
		return zero, err
	}
	return mysqlTerminalServingEvidence{
		Endpoint:         endpointWitness,
		EndpointRevision: endpointRev,
		Report:           report,
		Witness:          servingWitness,
		AccessGuard:      accessGuard,
		Conditions:       append(append(servingGuards, endpointGuards...), accessGuard),
	}, nil
}

func validateMySQLInstanceFinishPublication(ref AttemptRef, loaded snapshot, inputs InstanceInputs,
	runtime *agentpb.BackingInstanceRuntime, keys []string, values []*keyvalue.KeyValue,
) ([]keyvalue.Condition, error) {
	view, plan, progress := loaded.view, loaded.state.Plan, loaded.state.Cutover
	guards := make([]keyvalue.Condition, len(keys))
	for i, row := range values {
		if row == nil || row.Key != keys[i] || row.Version != 1 || row.ModRevision != view.Attempt.Revision {
			return nil, invalidMySQLInstanceFinish()
		}
		guards[i] = keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision}
	}
	history, err := decode[mysqlServingPublication](
		mysqlServingPublicationKind,
		values[0],
		keys[0],
		view.Work.ReadRevision,
	)
	if err != nil || history.Attempt != ref || history.ServingProof != progress.Receipts[5].Proof ||
		history.FenceProof != progress.Receipts[1].Proof ||
		ids.Validate(ids.KindTask, history.OriginalDesiredID) != nil ||
		history.OriginalDesiredID == ref.TaskID ||
		history.OriginalDesiredRevision <= 0 ||
		history.OriginalDesiredRevision >= view.Attempt.Revision ||
		!bytes.Equal(history.OriginalRuntime, inputs.PriorRuntime) ||
		!bytes.Equal(history.OriginalAbsence, inputs.PriorAbsence) {
		return nil, invalidMySQLInstanceFinish()
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	if err != nil {
		return nil, err
	}
	defer clear(artifact)
	compiled, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(values[2].Value)
	if err != nil || compiled.EnvironmentID != plan.Environment || compiled.RevisionID != ref.TaskID ||
		compiled.BackingRuntime != nil ||
		compiled.RenderGeneration != runtime.GetRenderGeneration() ||
		!bytes.Equal(compiled.ComposeArtifact, artifact) {
		return nil, invalidMySQLInstanceFinish()
	}
	seal, err := blueprints.DecodeEnvironmentBlueprintSeal(values[1].Value)
	if err != nil || seal.RevisionID != ref.TaskID || seal.EnvironmentID != plan.Environment ||
		seal.RenderGeneration != compiled.RenderGeneration {
		return nil, invalidMySQLInstanceFinish()
	}
	return guards, nil
}

func invalidMySQLInstanceFinish() error {
	return conflict("MySQL restore terminal Work differs from its immutable serving receipt and Blueprint publication")
}
