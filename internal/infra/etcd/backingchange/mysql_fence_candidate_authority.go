package backingchange

import (
	"bytes"
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// MySQLFenceCandidateAuthority is the immutable, secret-free candidate bundle
// for the currently granted FenceOriginal stage. The Controller must confirm
// Conditions with the current authenticated session before delivery.
type MySQLFenceCandidateAuthority struct {
	Attempt           workexecution.Attempt
	Plan              change.Plan
	Inputs            InstanceInputs
	Fence             change.Effect
	FenceRevision     int64
	FenceGranted      time.Time
	Verified          change.Receipt
	Dormant           executionplan.DormantBackingCandidate
	Launch            *agentpb.BackingChangeCandidateLaunch
	Loader            executionplan.MySQLLoaderObservation
	Shutdown          *agentpb.BackingChangeMySQLShutdownIntent
	Stopped           *agentpb.BackingChangeMySQLCleanStop
	Transfer          *agentpb.BackingChangeMySQLTransferIntent
	Adopted           *agentpb.BackingChangeMySQLTransferred
	CertificateSHA256 [32]byte
	ReviewedConsumers []executionplan.MySQLFenceConsumer
	Conditions        []keyvalue.Condition
}

const (
	mySQLHistoryGrant = iota
	mySQLHistoryLaunch
	mySQLHistoryLoader
	mySQLHistoryShutdown
	mySQLHistoryStop
	mySQLHistoryTransfer
	mySQLHistoryAdopted
	mySQLHistoryDormant
	mySQLHistoryReceipt
	mySQLHistoryRecords
)

type retainedMySQLFenceHistory struct {
	Launch    *agentpb.BackingChangeCandidateLaunch
	Loader    executionplan.MySQLLoaderObservation
	Shutdown  *agentpb.BackingChangeMySQLShutdownIntent
	Stopped   *agentpb.BackingChangeMySQLCleanStop
	Transfer  *agentpb.BackingChangeMySQLTransferIntent
	Adopted   *agentpb.BackingChangeMySQLTransferred
	Candidate mySQLInstanceAccessCandidate
}

// ReadMySQLFenceCandidateAuthority reopens the original boot, loader, clean
// shutdown, transfer, and verified candidate from the current revision. It
// cannot regrant VerifyCandidate, write an observation or release credentials.
func (repository *Repository) ReadMySQLFenceCandidateAuthority(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	at time.Time,
) (MySQLFenceCandidateAuthority, error) {
	var zero MySQLFenceCandidateAuthority
	if fenceRevision <= 0 {
		return zero, conflict("MySQL fence readback requires an already committed second effect")
	}
	authority, err := repository.loadMySQLFence(ctx, ref, revision, fenceRevision, at)
	if err != nil {
		return zero, err
	}
	if len(authority.grant.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(authority.grant.Change.Mutations)
		return zero, conflict("MySQL fence readback cannot produce a new effect mutation")
	}
	result := MySQLFenceCandidateAuthority{
		Attempt:       authority.attempt,
		Plan:          authority.plan,
		Inputs:        authority.grant.Inputs,
		Fence:         authority.grant.Effect,
		FenceRevision: fenceRevision,
		FenceGranted:  authority.grantedAt,
		Verified:      authority.verified,
		Dormant:       authority.candidate,
		Conditions:    authority.grant.Change.Conditions,
	}
	if err := repository.readMySQLFenceHistoricalCandidate(ctx, ref, revision, &result); err != nil {
		return zero, err
	}
	if err := repository.bindMySQLFenceCandidateAccess(ctx, ref, revision, &result, at); err != nil {
		return zero, err
	}
	return result, nil
}

func (repository *Repository) bindMySQLFenceCandidateAccess(ctx context.Context, ref AttemptRef, revision int64,
	result *MySQLFenceCandidateAuthority, at time.Time,
) error {
	if len(result.Inputs.Access) == 0 {
		return nil
	}
	access, err := repository.ReadMySQLCommittedCandidateAccess(ctx, ref, revision, at)
	if err != nil {
		return err
	}
	if access.Proof == nil || access.Dormant != result.Dormant || access.Proof.Consumers != result.Plan.Consumers {
		return invalidMySQLInstanceAccessProof()
	}
	result.Conditions, err = keyvalue.MergeExactGuards(result.Conditions, access.Conditions)
	if err != nil {
		return err
	}
	result.CertificateSHA256 = access.Proof.CertificateSHA256
	result.bindReviewedConsumers()
	return nil
}

func (result *MySQLFenceCandidateAuthority) bindReviewedConsumers() {
	result.ReviewedConsumers = make([]executionplan.MySQLFenceConsumer, 0, len(result.Inputs.Access))
	for _, consumer := range result.Inputs.Access {
		result.ReviewedConsumers = append(result.ReviewedConsumers, executionplan.MySQLFenceConsumer{
			AttachID: consumer.AttachID, TenantID: consumer.TenantID, ProjectID: consumer.ProjectID,
			EnvironmentID: consumer.EnvironmentID, ServiceID: consumer.ServiceID,
		})
	}
	slices.SortFunc(result.ReviewedConsumers, func(a, b executionplan.MySQLFenceConsumer) int {
		return strings.Compare(a.AttachID, b.AttachID)
	})
}

func (repository *Repository) readMySQLFenceHistoricalCandidate(ctx context.Context, ref AttemptRef, revision int64,
	result *MySQLFenceCandidateAuthority,
) error {
	keys := mySQLFenceHistoryKeys(ref.WorkID)
	values, err := repository.readExact(ctx, revision, keys[:]...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(values)
	history, guards, err := openRetainedMySQLFenceHistory(ref, revision, result, keys, values)
	if err != nil {
		return err
	}
	initial := PreparedInstanceGrant{PreparedGrant: PreparedGrant{
		Effect: result.Verified.Effect, ReplayRevision: values[mySQLHistoryGrant].ModRevision,
		Change: workqueue.Change{Conditions: guards[:1]},
	}, Inputs: result.Inputs}
	index, err := repository.PrepareInstanceRestoreSourceIndex(ctx, ref, revision, initial)
	if err != nil {
		return err
	}
	if len(index.Mutations) != 0 {
		keyvalue.ClearMutationValues(index.Mutations)
		return conflict("MySQL fence readback cannot recreate its original source authority")
	}
	guards, err = keyvalue.MergeExactGuards(guards, index.Conditions)
	if err != nil {
		return err
	}
	result.Conditions, err = keyvalue.MergeExactGuards(result.Conditions, guards)
	if err != nil {
		return err
	}
	result.Launch, result.Loader = history.Launch, history.Loader
	result.Shutdown, result.Stopped, result.Transfer, result.Adopted = history.Shutdown, history.Stopped, history.Transfer, history.Adopted
	return nil
}

func mySQLFenceHistoryKeys(workID string) [mySQLHistoryRecords]string {
	return [mySQLHistoryRecords]string{
		mySQLHistoryGrant: GrantKey(
			workID,
			1,
		), mySQLHistoryLaunch: CandidateLaunchKey(workID), mySQLHistoryLoader: mysqlLoaderKey(workID),
		mySQLHistoryShutdown: mysqlHandoffKey(workID, executionplan.MySQLShutdownIntent),
		mySQLHistoryStop:     mysqlHandoffKey(workID, executionplan.MySQLCleanStop),
		mySQLHistoryTransfer: mysqlHandoffKey(workID, executionplan.MySQLTransferIntent),
		mySQLHistoryAdopted:  mysqlHandoffKey(workID, executionplan.MySQLTransferred),
		mySQLHistoryDormant:  mysqlDormantKey(workID), mySQLHistoryReceipt: ReceiptKey(workID, 1),
	}
}

func openRetainedMySQLFenceHistory(ref AttemptRef, revision int64, result *MySQLFenceCandidateAuthority,
	keys [mySQLHistoryRecords]string, values []*keyvalue.KeyValue,
) (retainedMySQLFenceHistory, []keyvalue.Condition, error) {
	var zero retainedMySQLFenceHistory
	guards, err := mySQLFenceHistoryGuards(keys, values, revision, result.FenceRevision)
	if err != nil {
		return zero, nil, err
	}
	grant, err := decode[storedGrant](grantKind, values[mySQLHistoryGrant], keys[mySQLHistoryGrant], revision)
	if err != nil || grant.Attempt != ref || grant.Effect != result.Verified.Effect {
		return zero, nil, conflict("MySQL fence history differs from the original candidate grant")
	}
	receipt, err := decode[storedReceipt](receiptKind, values[mySQLHistoryReceipt], keys[mySQLHistoryReceipt], revision)
	if err != nil || receipt.Attempt != ref || receipt.Report.GrantRevision != values[mySQLHistoryGrant].ModRevision ||
		receipt.Report.Receipt != result.Verified {
		return zero, nil, conflict("MySQL fence history differs from the committed candidate receipt")
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(result.Inputs.Runtime, result.Plan)
	if err != nil {
		return zero, nil, err
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		result.Attempt,
		result.Plan,
		grant.Effect,
		result.Inputs.Artifact,
	)
	if err != nil {
		return zero, nil, err
	}
	boot, err := openMySQLFenceHistoryLaunch(values[mySQLHistoryLaunch].Value, result.Attempt,
		values[mySQLHistoryGrant].ModRevision, artifact.GetArchive().GetFormat())
	if err != nil {
		return zero, nil, err
	}
	loader, err := readCandidateCheckpoint[executionplan.MySQLLoaderObservation](values[mySQLHistoryLoader],
		keys[mySQLHistoryLoader], values[mySQLHistoryLaunch].ModRevision, revision)
	if err != nil {
		return zero, nil, err
	}
	if err := executionplan.ValidateMySQLLoaderObservation(loader, boot, result.Attempt, result.Plan, artifact, runtime, result.FenceGranted); err != nil {
		return zero, nil, err
	}
	handoffAuthority := mySQLHandoffAuthority{boot: boot, loader: loader, plan: result.Plan, at: result.FenceGranted,
		deadline: result.Attempt.Deadline, catalog: hex.EncodeToString(artifact.GetArchive().GetCatalogInventorySha256())}
	history, err := openMySQLFenceHandoffHistory(keys, values, revision, handoffAuthority)
	if err != nil {
		return zero, nil, err
	}
	dormant, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](values[mySQLHistoryDormant],
		keys[mySQLHistoryDormant], values[mySQLHistoryAdopted].ModRevision, revision)
	if err != nil || dormant != result.Dormant {
		return zero, nil, conflict("MySQL fence history does not preserve the acknowledged dormant replacement")
	}
	if _, err := executionplan.ValidateDormantMySQLCandidate(dormant, result.Plan, runtime, history.Shutdown, history.Adopted); err != nil {
		return zero, nil, err
	}
	if err := executionplan.ValidateVerifiedMySQLCandidate(dormant, result.Plan, runtime, result.Verified); err != nil {
		return zero, nil, err
	}
	history.Launch, history.Loader = boot, loader
	history.Candidate = mySQLInstanceAccessCandidate{launch: boot, loader: loader, artifact: artifact, runtime: runtime}
	return history, guards, nil
}

func mySQLFenceHistoryGuards(keys [mySQLHistoryRecords]string, values []*keyvalue.KeyValue, revision,
	fenceRevision int64,
) ([]keyvalue.Condition, error) {
	if len(values) != len(keys) {
		return nil, conflict("MySQL fence history is missing its original candidate checkpoints")
	}
	guards := make([]keyvalue.Condition, len(keys))
	var previous int64
	for index, value := range values {
		if value == nil || value.Key != keys[index] || value.Version != 1 || value.ModRevision <= previous ||
			value.ModRevision > revision || fenceRevision > 0 && value.ModRevision >= fenceRevision {
			return nil, conflict("MySQL fence history lacks the original ordered candidate checkpoints")
		}
		previous = value.ModRevision
		guards[index] = keyvalue.Condition{Key: value.Key, ModRevision: value.ModRevision}
	}
	return guards, nil
}

func openMySQLFenceHistoryLaunch(raw []byte, attempt workexecution.Attempt, grantRevision int64,
	format agentpb.BackupInstanceArchiveFormat,
) (*agentpb.BackingChangeCandidateLaunch, error) {
	boot := &agentpb.BackingChangeCandidateLaunch{}
	if len(raw) == 0 || len(raw) > maximumCandidateLaunchBytes || proto.Unmarshal(raw, boot) != nil ||
		format != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return nil, conflict("MySQL fence history lacks a durable MySQL boot identity")
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(boot)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, conflict("MySQL fence history boot identity is not canonical")
	}
	wireAttempt, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	scope := &agentpb.BackingChangeLaunchRequest{Attempt: wireAttempt, EffectSequence: 1, GrantRevision: grantRevision,
		Action: &agentpb.BackingChangeLaunchRequest_Record{Record: boot}}
	if err := executionplan.ValidateBackingChangeLaunch(scope, attempt, format); err != nil {
		return nil, err
	}
	return boot, nil
}

func openMySQLFenceHandoffHistory(keys [mySQLHistoryRecords]string, values []*keyvalue.KeyValue, revision int64,
	authority mySQLHandoffAuthority,
) (retainedMySQLFenceHistory, error) {
	var result retainedMySQLFenceHistory
	for step := executionplan.MySQLShutdownIntent; step <= executionplan.MySQLTransferred; step++ {
		index := int(step-executionplan.MySQLShutdownIntent) + mySQLHistoryShutdown
		encoded, err := readCandidateCheckpoint[string](
			values[index],
			keys[index],
			values[index-1].ModRevision,
			revision,
		)
		if err != nil {
			return retainedMySQLFenceHistory{}, err
		}
		observed, err := executionplan.OpenMySQLHandoffEvidence(step, encoded)
		if err != nil {
			return retainedMySQLFenceHistory{}, err
		}
		if err := authority.validate(step, observed); err != nil {
			return retainedMySQLFenceHistory{}, err
		}
		switch step {
		case executionplan.MySQLShutdownIntent:
			result.Shutdown = observed.GetShutdownIntent()
		case executionplan.MySQLCleanStop:
			result.Stopped = observed.GetCleanStop()
		case executionplan.MySQLTransferIntent:
			result.Transfer = observed.GetTransferIntent()
		case executionplan.MySQLTransferred:
			result.Adopted = observed.GetTransferred()
		}
	}
	return result, nil
}
