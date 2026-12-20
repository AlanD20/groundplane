package agent

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLDormantReplayReadsOnlyItsExactCompletedTransfer(t *testing.T) {
	now := time.Now().UTC()
	const uuid = "11111111-2222-3333-4444-555555555555"
	retained := retainedMySQLHandoff{intent: mysqlrestorecandidate.HandoffIntent{
		Storage: mysqlrestorecandidate.HandoffStorage{Device: 5, Inode: 11},
		Restored: mysqlrestorecandidate.RestoredEvidence{Boot: mysqlrestorecandidate.BootEvidence{
			Runtime: mysqlinstancebackup.Runtime{StartedAt: now.Add(-time.Hour), ServerUUID: uuid},
		}},
	}, request: mysql84protocol.InstanceCandidateRequest{PointID: "original"}}
	target := mysqlrestorecandidate.StorageTarget{CandidateVolumeID: "exact"}
	stop := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_CleanStop{
			CleanStop: &agentpb.BackingChangeMySQLCleanStop{FinishedAtUnixNano: now.UnixNano(),
				ShutdownLogSha256: bytes.Repeat([]byte{0x51}, 32)}},
	}
	intent := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_TransferIntent{
			TransferIntent: &agentpb.BackingChangeMySQLTransferIntent{Device: 5, Inode: 15}},
	}
	transferred := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_Transferred{
			Transferred: &agentpb.BackingChangeMySQLTransferred{DockerVolume: "managed volume", ServerUuid: uuid,
				TreeSha256: bytes.Repeat([]byte{0x49}, 32), Bytes: 4096, Entries: 6, TargetDevice: 5, TargetInode: 15}},
	}
	transportErr := errors.New("no committed response available")
	before := []agentpb.BackingChangeMySQLHandoffStage{
		executionplan.MySQLCleanStop,
		executionplan.MySQLTransferIntent,
		executionplan.MySQLTransferred,
	}
	for _, trial := range []struct {
		name         string
		stop         *agentpb.BackingChangeMySQLHandoffObservation
		transferred  *agentpb.BackingChangeMySQLHandoffObservation
		transportErr error
		wantEvidence bool
		wantFailure  bool
	}{
		{"complete", stop, transferred, nil, true, false},
		{"missing transfer is prospective", stop, nil, nil, false, false},
		{"ambiguous transfer blocks another copy", stop, nil, transportErr, false, true},
		{"foreign adopted inode", stop, withMySQLTestTransfer(transferred, func(proof *agentpb.BackingChangeMySQLTransferred) {
			proof.TargetInode++
		}), nil, false, true},
		{"foreign server UUID", stop, withMySQLTestTransfer(transferred, func(proof *agentpb.BackingChangeMySQLTransferred) {
			proof.ServerUuid = "22222222-2222-3333-4444-555555555555"
		}), nil, false, true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			var visited []agentpb.BackingChangeMySQLHandoffStage
			checkpoint := func(_ context.Context, stage agentpb.BackingChangeMySQLHandoffStage,
				submitted *agentpb.BackingChangeMySQLHandoffObservation,
			) (*agentpb.BackingChangeMySQLHandoffObservation, error) {
				if submitted != nil {
					t.Fatal("resumed dormant replay attempted to rewrite transfer authority")
				}
				visited = append(visited, stage)
				switch stage {
				case executionplan.MySQLCleanStop:
					return trial.stop, nil
				case executionplan.MySQLTransferIntent:
					return intent, nil
				case executionplan.MySQLTransferred:
					return trial.transferred, trial.transportErr
				default:
					t.Fatal("resumed dormant replay read a foreign stage")
					return nil, nil
				}
			}
			proof, err := readMySQLDormantAdoption(t.Context(), retained, target, checkpoint)
			if (proof != nil) != trial.wantEvidence || (err != nil) != trial.wantFailure ||
				!slices.Equal(visited, before) {
				t.Fatalf("replayed wrong transfer or stage authority: %v %v", visited, err)
			}
			if proof != nil && (proof.Request != retained.request || proof.Evidence.Intent.Target != target ||
				proof.Evidence.Intent.Inode != transferred.GetTransferred().GetTargetInode() ||
				!proof.Evidence.Intent.Source.FinishedAt.Equal(now) || proof.Evidence.ServerUUID != uuid) {
				t.Fatal("readback changed the exact source generation or managed adoption")
			}
		})
	}
}

func withMySQLTestTransfer(value *agentpb.BackingChangeMySQLHandoffObservation,
	edit func(*agentpb.BackingChangeMySQLTransferred),
) *agentpb.BackingChangeMySQLHandoffObservation {
	changed := proto.CloneOf(value)
	edit(changed.GetTransferred())
	return changed
}
