package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedMySQLStart struct {
	Forward          workexecution.Attempt
	Replacement      workexecution.Identity
	Plan             change.Plan
	Cutover          change.Cutover
	Inputs           InstanceInputs
	FinalData        *agentpb.BackingChangeMySQLCommittedFinalData
	Start            MySQLCandidateStartAdmission
	StartIntent      *agentpb.BackingChangeMySQLCandidateStartRequest
	StartProof       *agentpb.BackingChangeMySQLCandidateStartAck
	GrantRevision    int64
	GrantAt          time.Time
	DispatchRevision int64
	AdmittedAt       time.Time
	Conditions       []keyvalue.Condition
}

func (inspection *InterruptedMySQLStart) Clear() {
	clearInterruptedPostgresServingInputs(inspection.Inputs)
	inspection.Inputs = InstanceInputs{}
}

// ReadInterruptedMySQLStart reopens the original Start admission without
// authorizing another dispatch. A zero result is not proof of no host effect.
// The caller must fence the returned comparisons with the replacement session.
func (repository *Repository) ReadInterruptedMySQLStart(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (_ InterruptedMySQLStart, resultErr error) {
	var zero InterruptedMySQLStart
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	effect := cutover.Pending
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 3 ||
		effect == nil || effect.Step != change.EnableCandidate || effect.Sequence != 4 {
		return zero, nil
	}
	identified, _, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	runtime, _, err := identified.validate(plan, ref.Executor.HostID)
	clearInterruptedPostgresServingInputs(identified)
	if err != nil {
		return zero, err
	}
	if runtime.GetMysqlRestoreTool() == nil {
		return zero, nil
	}
	if view.CurrentExecutor || !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		checkpoint.Record == nil || checkpoint.Record.Sequence != 7 || checkpoint.Revision != loaded.stateRevision ||
		checkpoint.Record.RecordedAt.Before(*attempt.StartedAt) || at.Before(checkpoint.Record.RecordedAt) ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidInterruptedMySQLStart()
	}
	executor, err := repository.readInterruptedMySQLServingExecutor(ctx, revision, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	dispatch, dispatchRevision, dispatchGuards, err := repository.readInterruptedMySQLStartDispatch(
		ctx,
		ref,
		loaded,
		at,
	)
	if err != nil || dispatchRevision == 0 {
		return zero, err
	}
	fence, fenceRevision, err := repository.readMySQLCommittedFenceBasis(
		ctx,
		ref,
		revision,
		loaded,
		dispatch.AdmittedAt,
	)
	if err != nil {
		return zero, err
	}
	inputs := fence.Candidate.Inputs
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	access, err := repository.readInterruptedMySQLStartAccess(ctx, ref, revision, &fence.Candidate, dispatch.Process)
	if err != nil {
		return zero, err
	}
	fenceGuards, err := repository.readInterruptedMySQLStartFenceActions(ctx, ref, loaded, fence, fenceRevision)
	if err != nil {
		return zero, err
	}
	final, finalGuards, err := repository.readCommittedMySQLFinalDataTranscript(
		ctx,
		ref,
		revision,
		loaded,
		fence,
		fenceRevision,
		dispatch.AdmittedAt,
	)
	if err != nil {
		return zero, err
	}
	proof, err := executionplan.DecodeMySQLFinalDataReport(final.GetReport())
	if err != nil || proof.Observation != dispatch.Request.Candidate ||
		final.GetAck().GetReceiptRevision() >= dispatch.Request.GrantRevision ||
		proof.ObservedAt.After(checkpoint.Record.RecordedAt) {
		return zero, invalidInterruptedMySQLStart()
	}
	intent, err := executionplan.EncodeMySQLCandidateStartRequest(attempt, executionplan.MySQLCandidateStartLookup,
		executionplan.MySQLCandidateStartWireIntent(dispatch.Request))
	if err != nil {
		return zero, err
	}
	startProof, err := executionplan.EncodeMySQLCandidateStartAck(intent, &executionplan.MySQLCandidateStartWireProof{
		Revision: dispatchRevision, AdmittedAt: dispatch.AdmittedAt,
	})
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), []keyvalue.Condition{executor, access},
		dispatchGuards, fence.Candidate.Conditions, fenceGuards, finalGuards, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	return InterruptedMySQLStart{
		Forward:          attempt,
		Replacement:      replacement,
		Plan:             plan,
		Cutover:          cutover,
		Inputs:           inputs,
		FinalData:        final,
		Start:            dispatch,
		StartIntent:      intent,
		StartProof:       startProof,
		GrantRevision:    checkpoint.Revision,
		GrantAt:          checkpoint.Record.RecordedAt,
		DispatchRevision: dispatchRevision,
		AdmittedAt:       dispatch.AdmittedAt,
		Conditions:       guards,
	}, nil
}

func (repository *Repository) readInterruptedMySQLStartDispatch(ctx context.Context, ref AttemptRef, loaded snapshot,
	at time.Time,
) (MySQLCandidateStartAdmission, int64, []keyvalue.Condition, error) {
	var zero MySQLCandidateStartAdmission
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	pending, checkpoint := loaded.state.Cutover.Pending, loaded.view.Checkpoint
	if pending == nil || checkpoint.Record == nil || pending.Step != change.EnableCandidate ||
		pending.Sequence != 4 || checkpoint.Record.Sequence != 7 || checkpoint.Revision != loaded.stateRevision {
		return zero, 0, nil, invalidInterruptedMySQLStart()
	}
	grantKey, dispatchKey := GrantKey(workID, 4), mysqlCandidateStartKey(workID)
	keys := []string{grantKey, dispatchKey, ReceiptKey(workID, 4), mysqlCandidateEnabledKey(workID),
		GrantKey(workID, 5), ReceiptKey(workID, 5), mysqlDirectEndpointKey(workID),
		GrantKey(workID, 6), ReceiptKey(workID, 6), mysqlVerifyServingKey(workID), mysqlServingAccessKey(workID),
		mysqlServingPublicationKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != checkpoint.Revision ||
		grant != (storedGrant{Attempt: ref, Effect: *pending}) {
		return zero, 0, nil, invalidInterruptedMySQLStart()
	}
	guards := []keyvalue.Condition{{Key: grantKey, ModRevision: checkpoint.Revision}}
	for index, row := range rows[2:] {
		if row != nil {
			return zero, 0, nil, invalidInterruptedMySQLStart()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+2]})
	}
	row := rows[1]
	if row == nil {
		return zero, 0, nil, nil
	}
	saved, err := decode[MySQLCandidateStartAdmission](mysqlCandidateStartKind, row, dispatchKey, revision)
	expected, request := *pending, saved.Request
	generation, generationErr := request.Candidate.Candidate.Generation()
	if err != nil || row.Version != 1 || row.ModRevision <= checkpoint.Revision || saved.Attempt != ref ||
		request.Grant != expected || request.GrantRevision != checkpoint.Revision || request.FinalDataProof != expected.After ||
		request.Candidate.Validate() != nil || generationErr != nil || generation != expected.Target || saved.Process == ([16]byte{}) ||
		!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || saved.AdmittedAt.Before(checkpoint.Record.RecordedAt) ||
		saved.AdmittedAt.After(at) || !saved.AdmittedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, 0, nil, invalidInterruptedMySQLStart()
	}
	return saved, row.ModRevision, append(
		guards,
		keyvalue.Condition{Key: dispatchKey, ModRevision: row.ModRevision},
	), nil
}

func (repository *Repository) readInterruptedMySQLStartFenceActions(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	authority MySQLFinalDataAuthority,
	fenceRevision int64,
) ([]keyvalue.Condition, error) {
	revision := loaded.view.Work.ReadRevision
	fence := loaded.state.Cutover.Receipts[1]
	witness, recordedRevision, guards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		fence,
		mysqlFenceReceiptKey(ref.WorkID),
		mysqlFenceReceiptKind,
	)
	if err != nil || recordedRevision != fenceRevision {
		return nil, invalidInterruptedMySQLStart()
	}
	_, prior, err := authority.Candidate.Inputs.validate(loaded.state.Plan, ref.Executor.HostID)
	if err != nil {
		return nil, err
	}
	var target change.FenceTarget
	var storage change.MySQLFenceStorage
	if prior.Runtime != nil && witness.Request.Present != nil {
		target, storage = prior.Runtime.Target, witness.Request.Present.Storage
	}
	actions, err := repository.readMySQLFenceActions(ctx, ref, revision, witness.Request.GrantRevision, target, storage)
	if err != nil || actions.disabledRevision != witness.DisabledRevision ||
		actions.shutdownRevision != witness.ShutdownRevision ||
		actions.shutdownRevision >= fenceRevision {
		return nil, invalidInterruptedMySQLStart()
	}
	if err := validateMySQLFenceObservation(witness.Request, prior, authority.Candidate.Dormant, actions,
		witness.GrantedAt, reviewedMySQLFenceAttachIDs(authority.Candidate.Inputs.Access)); err != nil {
		return nil, err
	}
	return append(guards, actions.conditions...), nil
}

func (repository *Repository) readInterruptedMySQLStartAccess(ctx context.Context, ref AttemptRef, revision int64,
	candidate *MySQLFenceCandidateAuthority, originalProcess [16]byte,
) (keyvalue.Condition, error) {
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	if len(candidate.Inputs.Access) == 0 && rows[0] == nil {
		return keyvalue.Condition{Key: key}, nil
	}
	if len(candidate.Inputs.Access) == 0 || rows[0] == nil {
		return keyvalue.Condition{}, invalidInterruptedMySQLStart()
	}
	return openInterruptedMySQLStartAccess(candidate, ref, revision, key, rows[0], originalProcess)
}

func openInterruptedMySQLStartAccess(candidate *MySQLFenceCandidateAuthority, ref AttemptRef, revision int64,
	key string, row *keyvalue.KeyValue, originalProcess [16]byte,
) (keyvalue.Condition, error) {
	plan, attempt := candidate.Plan, candidate.Attempt
	historyKeys := mySQLFenceHistoryKeys(ref.WorkID)
	var grant, launch, loader, shutdown int64
	for _, guard := range candidate.Conditions {
		switch guard.Key {
		case historyKeys[mySQLHistoryGrant]:
			grant = guard.ModRevision
		case historyKeys[mySQLHistoryLaunch]:
			launch = guard.ModRevision
		case historyKeys[mySQLHistoryLoader]:
			loader = guard.ModRevision
		case historyKeys[mySQLHistoryShutdown]:
			shutdown = guard.ModRevision
		}
	}
	if originalProcess == ([16]byte{}) || plan.RestoreArtifact == nil || grant <= 0 ||
		launch <= grant || loader <= launch || shutdown <= loader {
		return keyvalue.Condition{}, invalidInterruptedMySQLStart()
	}
	archive, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		attempt,
		plan,
		candidate.Verified.Effect,
		candidate.Inputs.Artifact,
	)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(candidate.Inputs.Runtime, plan)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	basis := mySQLInstanceAccessBasis{Attempt: ref, ProcessGeneration: originalProcess, GrantRevision: grant,
		LaunchRevision: launch, LoaderRevision: loader, RuntimeInput: plan.CandidateInput, Artifact: *plan.RestoreArtifact,
		Consumers: plan.Consumers, Deadline: attempt.Deadline}
	credentials := 0
	for _, consumer := range candidate.Inputs.Access {
		if consumer.AttachID == consumer.CredentialAttachID {
			credentials++
		}
	}
	saved, err := openMySQLInstanceAccessProof(
		row,
		key,
		revision,
		basis,
		mySQLInstanceAccessCandidate{
			launch:   candidate.Launch,
			loader:   candidate.Loader,
			artifact: archive,
			runtime:  runtime,
		},
		len(candidate.Inputs.Access),
		credentials,
		candidate.FenceGranted,
	)
	if err != nil ||
		!matchesMySQLCommittedAccessHandoff(
			saved,
			row.ModRevision,
			retainedMySQLFenceHistory{Shutdown: candidate.Shutdown},
			shutdown,
		) {
		return keyvalue.Condition{}, invalidInterruptedMySQLStart()
	}
	candidate.CertificateSHA256 = saved.Proof.CertificateSHA256
	candidate.bindReviewedConsumers()
	return keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}

func invalidInterruptedMySQLStart() error {
	return conflict(
		"interrupted MySQL start inspection requires the exact original admission and a newer Agent on the same host",
	)
}
