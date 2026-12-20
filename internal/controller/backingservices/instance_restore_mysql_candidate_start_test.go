package backingservices

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLCandidateStartCheckpointDispatchRequiresSessionGuardedCommit(t *testing.T) {
	const scopeKey, admissionKey = "/session", "/start"
	for _, trial := range []struct {
		name      string
		action    MySQLCandidateStartAction
		existing  bool
		stale     bool
		wantProof bool
		wantWrite bool
	}{
		{name: "first admission", action: AdmitMySQLCandidateStart, wantProof: true, wantWrite: true},
		{name: "first admission from retired session", action: AdmitMySQLCandidateStart, stale: true},
		{name: "existing admission on lookup", action: LookupMySQLCandidateStart, existing: true, wantProof: true},
		{name: "existing admission on repeated admit", action: AdmitMySQLCandidateStart, existing: true, wantProof: true},
		{name: "existing admission from retired session", action: AdmitMySQLCandidateStart, existing: true, stale: true},
		{name: "guarded absence", action: LookupMySQLCandidateStart},
		{name: "absence lookup from retired session", action: LookupMySQLCandidateStart, stale: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			now := time.Now().UTC()
			request := MySQLCandidateStartCheckpointRequest{
				Action: trial.action,
				Intent: native.MySQLCandidateStartRequest{GrantRevision: 41},
			}
			ref := native.AttemptRef{AttemptID: ids.New(ids.KindAttempt)}
			prepared := native.PreparedMySQLCandidateStart{
				Change: workqueue.Change{Conditions: []keyvalue.Condition{{Key: admissionKey}}},
			}
			store := &mysqlCandidateCheckpointStore{revision: 41, rows: map[string]int64{scopeKey: 40}}
			if trial.existing || trial.action == AdmitMySQLCandidateStart {
				prepared.Admission = &native.MySQLCandidateStartAdmission{
					Attempt:    ref,
					Request:    request.Intent,
					Process:    [16]byte{1},
					AdmittedAt: now,
				}
			}
			if trial.existing {
				store.revision = 42
				store.rows[admissionKey] = 42
				prepared.ReplayRevision = 42
				prepared.Change.Conditions[0].ModRevision = 42
			} else if trial.action == AdmitMySQLCandidateStart {
				prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: admissionKey, Value: []byte("exact start admission")}}
			}
			if trial.stale {
				store.revision++
				store.rows[scopeKey] = store.revision
			}
			queue, err := workqueue.NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			changes, err := native.NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			owner, err := NewInstanceRestoreWork(queue, changes)
			if err != nil {
				t.Fatal(err)
			}
			proof, err := owner.commitMySQLCandidateStartCheckpoint(t.Context(), request, ref, prepared,
				[]keyvalue.Condition{{Key: scopeKey, ModRevision: 40}})
			if (err != nil) != trial.stale || (proof != nil) != trial.wantProof ||
				(store.writes > 0) != trial.wantWrite {
				t.Fatalf("unexpected checkpoint result %+v, writes %d, error %v", proof, store.writes, err)
			}
			if proof != nil &&
				(proof.MayDispatch != trial.wantWrite || proof.Revision != 42 || !proof.AdmittedAt.Equal(now)) {
				t.Fatalf("checkpoint lost the original CAS proof: %+v", proof)
			}
		})
	}
}

func TestMySQLCandidateStartCheckpointRejectsMissingSessionAndChangedIntent(t *testing.T) {
	plan := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	fence := workexecution.Input{ID: plan.ID, SHA256: strings.Repeat("b", 64)}
	volume := ids.New(ids.KindVolume)
	candidate := executionplan.DormantBackingCandidate{
		Input: plan, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("1", 64),
		LocalImageID: "sha256:" + strings.Repeat(
			"d",
			64,
		), ConfigSHA256: sha256.Sum256([]byte("dormant candidate configuration")),
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 5, DataInode: 11,
	}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	request := MySQLCandidateStartCheckpointRequest{
		Attempt: &agentpb.WorkAttemptIdentity{},
		Action:  AdmitMySQLCandidateStart,
		Intent: native.MySQLCandidateStartRequest{
			Grant: change.Effect{
				Plan:     plan,
				Sequence: 4,
				Step:     change.EnableCandidate,
				Target:   generation,
				After:    fence,
			},
			GrantRevision: 41, FinalDataProof: fence,
			Candidate: executionplan.MySQLFinalDataObservation{
				Candidate:        candidate,
				ConsumerDockerID: strings.Repeat("3", 64),
				Storage: change.MySQLFenceStorage{
					Device:     5,
					Inode:      11,
					ServerUUID: "11111111-2222-3333-4444-555555555555",
				},
				CatalogSHA256: sha256.Sum256(
					[]byte("catalog"),
				),
				TreeSHA256: sha256.Sum256([]byte("data")),
				Bytes:      4096,
				Entries:    2,
			},
		},
	}
	if err := request.validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*MySQLCandidateStartCheckpointRequest){
		func(value *MySQLCandidateStartCheckpointRequest) { value.Action = "start" },
		func(value *MySQLCandidateStartCheckpointRequest) { value.Intent.Grant.After = workexecution.Input{} },
		func(value *MySQLCandidateStartCheckpointRequest) {
			value.Intent.Candidate.Candidate.ContainerID = strings.Repeat("2", 64)
		},
	} {
		altered := request
		change(&altered)
		if err := altered.validate(); err == nil {
			t.Fatal("foreign effect or candidate survived checkpoint validation")
		}
	}
	// With no authenticated work session, the wrapper must stop before any
	// repository read or admission even for a syntactically valid start intent.
	if proof, err := (&InstanceRestoreWork{}).MySQLCandidateStartCheckpoint(t.Context(), agentregistration.WorkAuthorization{}, request); err == nil ||
		proof != nil {
		t.Fatalf("unauthenticated start returned proof %+v and error %v", proof, err)
	}
}

type mysqlCandidateCheckpointStore struct {
	keyvalue.Store
	revision int64
	rows     map[string]int64
	writes   int
}

func (store *mysqlCandidateCheckpointStore) GetMany(_ context.Context, request keyvalue.GetManyRequest) (
	*keyvalue.GetManyResult, error,
) {
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if revision, ok := store.rows[key]; ok {
			values[index] = &keyvalue.KeyValue{Key: key, ModRevision: revision}
		}
	}
	return &keyvalue.GetManyResult{Values: values, ReadRevision: store.revision}, nil
}

func (store *mysqlCandidateCheckpointStore) MeasureTransaction(
	_ context.Context,
	guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (
	keyvalue.TransactionBudget, error,
) {
	return keyvalue.TransactionBudget{Operations: len(guards) + len(mutations)}, nil
}

func (store *mysqlCandidateCheckpointStore) Transact(
	_ context.Context,
	guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (
	keyvalue.TransactionResult, error,
) {
	for _, guard := range guards {
		if store.rows[guard.Key] != guard.ModRevision {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	store.revision++
	for _, mutation := range mutations {
		store.rows[mutation.Key] = store.revision
		store.writes++
	}
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}
