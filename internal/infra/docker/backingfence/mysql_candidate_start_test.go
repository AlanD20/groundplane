package backingfence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/moby/moby/api/types/container"
)

func TestMySQLCandidateStartBindsCommittedFinalDataAndExactEnableGrant(t *testing.T) {
	input, at := mySQLCandidateStartFixture(t)
	if _, err := openMySQLCandidateStart(input, at); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*MySQLCandidateStartInput){
		func(value *MySQLCandidateStartInput) { value.EnableRevision = value.FinalAck.GetReceiptRevision() },
		func(value *MySQLCandidateStartInput) { value.Enable.After.SHA256 = strings.Repeat("a", 64) },
		func(value *MySQLCandidateStartInput) { value.FinalData.Fence.Adopted.TreeSHA256[0] ^= 0xff },
		func(value *MySQLCandidateStartInput) { value.FinalAck = nil },
	} {
		mismatch := input
		change(&mismatch)
		if _, err := openMySQLCandidateStart(mismatch, at); err == nil {
			t.Fatal("foreign or uncommitted final data could authorize a candidate start")
		}
	}
}

func mySQLCandidateStartFixture(t *testing.T) (MySQLCandidateStartInput, time.Time) {
	t.Helper()
	finalData, at := mySQLFinalDataFixture(t)
	plan := finalData.Fence.Plan
	dormant := executionplan.DormantBackingCandidate{
		Input: plan.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("3", 64),
		LocalImageID: "sha256:" + strings.Repeat(
			"4",
			64,
		), ConfigSHA256: sha256.Sum256([]byte("exact prepared configuration")),
		DataVolumeID: plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume), DataDevice: 5, DataInode: 11,
	}
	generation, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	finalData.Fence.Dormant = dormant
	finalData.Fence.Verified.Observed = generation
	finalData.FinalDataGrant.Target = generation
	scope, err := executionplan.EncodeMySQLFinalDataScope(
		finalData.Fence.Attempt,
		finalData.FinalDataGrant,
		finalData.FinalDataRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	stored := backingchange.MySQLFenceStorage{
		Device:     dormant.DataDevice,
		Inode:      dormant.DataInode,
		ServerUUID: "11111111-2222-3333-4444-555555555555",
	}
	finalData.Fence.Adopted.Intent.Device, finalData.Fence.Adopted.Intent.Inode = stored.Device, stored.Inode
	finalData.Fence.Adopted.DockerVolume, finalData.Fence.Adopted.ServerUUID = dormant.DataDockerName, stored.ServerUUID
	finalData.Fence.Adopted.TreeSHA256 = sha256.Sum256([]byte("adopted MySQL data"))
	finalData.Fence.Adopted.Bytes, finalData.Fence.Adopted.Entries = 8192, 9
	catalog := sha256.Sum256([]byte("MySQL catalog"))
	finalData.Fence.Origin.ExpectedCatalogInventorySHA256 = hex.EncodeToString(catalog[:])
	report, err := executionplan.EncodeMySQLFinalDataReport(scope, executionplan.MySQLFinalDataReport{
		ObservedAt: at, Artifact: *plan.RestoreArtifact, FenceProof: finalData.FinalDataGrant.After,
		Observation: executionplan.MySQLFinalDataObservation{
			Candidate:        dormant,
			ConsumerDockerID: finalData.FenceReport.GetAbsence().GetConsumerDockerId(),
			Storage:          stored,
			CatalogSHA256:    catalog,
			TreeSHA256:       finalData.Fence.Adopted.TreeSHA256,
			Bytes:            finalData.Fence.Adopted.Bytes,
			Entries:          finalData.Fence.Adopted.Entries,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	final := backingchange.Receipt{Effect: finalData.FinalDataGrant, Observed: generation,
		Proof: workexecution.Input{ID: plan.ID, SHA256: strings.Repeat("b", 64)}}
	ack, err := executionplan.EncodeMySQLFinalDataAck(report, final, finalData.FinalDataRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	fence, err := executionplan.DecodeMySQLFenceReceiptAck(finalData.FenceAck, finalData.FenceReport)
	if err != nil {
		t.Fatal(err)
	}
	progress := beginMySQLFinalDataFixture(t, plan, backingchange.Cutover{
		Plan: finalData.Fence.Attempt.Input, Receipts: []backingchange.Receipt{finalData.Fence.Verified, fence, final},
	})
	return MySQLCandidateStartInput{FinalData: finalData, FinalReport: report, FinalAck: ack,
		Enable: *progress.Pending, EnableRevision: ack.GetReceiptRevision() + 1}, at
}

func TestMySQLCandidateStartDispatchesOnceAndReconcilesAmbiguousResponse(t *testing.T) {
	tests := []struct {
		name       string
		existing   bool
		denyFirst  bool
		wrongClaim bool
		fenceMoves bool
		running    bool
		steps      []string
	}{
		{
			name:    "lost Docker response follows one real start",
			running: true,
			steps:   []string{"lookup", "tree", "admit", "fence", "start", "read"},
		},
		{name: "existing claim is read-only", existing: true, running: true, steps: []string{"lookup", "read"}},
		{
			name:     "existing claim on a still-created candidate cannot start it",
			existing: true,
			steps:    []string{"lookup", "read"},
		},
		{
			name:      "concurrent first admission wins",
			denyFirst: true,
			running:   true,
			steps:     []string{"lookup", "tree", "admit", "read"},
		},
		{name: "foreign admission cannot dispatch", wrongClaim: true, steps: []string{"lookup", "tree", "admit"}},
		{
			name:       "changed final fence prevents dispatch",
			fenceMoves: true,
			steps:      []string{"lookup", "tree", "admit", "fence"},
		},
	}
	for _, trial := range tests {
		t.Run(trial.name, func(t *testing.T) {
			now := time.Now().UTC()
			scope := mySQLCandidateStartScope{verified: now.Add(-time.Hour), intent: MySQLCandidateStartIntent{
				Attempt: workexecution.Attempt{
					ID:        ids.New(ids.KindAttempt),
					StartedAt: &now,
					Deadline:  now.Add(time.Hour),
				}, GrantRevision: 42,
				Grant: backingchange.Effect{Step: backingchange.EnableCandidate, Sequence: 4},
			}}
			saved := MySQLCandidateStartAdmission{Intent: scope.intent, Revision: 43, AdmittedAt: now}
			steps := []string{}
			authority := MySQLCandidateStartAuthority{
				Lookup: func(context.Context, MySQLCandidateStartIntent) (*MySQLCandidateStartAdmission, error) {
					steps = append(steps, "lookup")
					if trial.existing {
						return &saved, nil
					}
					return nil, nil
				},
				Admit: func(context.Context, MySQLCandidateStartIntent) (MySQLCandidateStartAdmission, bool, error) {
					steps = append(steps, "admit")
					if trial.wrongClaim {
						saved.Intent.GrantRevision++
					}
					return saved, !trial.denyFirst, nil
				},
			}
			runtime := mySQLCandidateStartRuntime{
				verifyTree: func(context.Context) error { steps = append(steps, "tree"); return nil },
				verifyFence: func(context.Context) error {
					steps = append(steps, "fence")
					if trial.fenceMoves {
						return errors.New("original fence changed")
					}
					return nil
				},
				start: func(context.Context) error { steps = append(steps, "start"); return errors.New("Docker response lost") },
				readRunning: func(context.Context, MySQLCandidateStartAdmission) (MySQLStartedCandidate, error) {
					steps = append(steps, "read")
					if trial.running {
						return MySQLStartedCandidate{StartedAt: now}, nil
					}
					return MySQLStartedCandidate{}, errors.New("no exact running generation")
				},
			}
			observed, err := runMySQLCandidateStart(t.Context(), scope, authority, runtime)
			if (err == nil) != trial.running || observed.StartedAt.IsZero() == trial.running ||
				!slices.Equal(steps, trial.steps) {
				t.Fatalf("unexpected start or replay: %v, %v", steps, err)
			}
		})
	}
}

func TestMySQLCandidateRunningRequiresRecordedStartAndExclusiveBridge(t *testing.T) {
	for _, trial := range []struct {
		name     string
		change   func(*censusDocker, *mySQLFenceCensus, *MySQLCandidateStartAdmission)
		wantFail bool
	}{
		{name: "exact admitted serving generation"},
		{name: "Docker start predates admission", wantFail: true, change: func(_ *censusDocker, _ *mySQLFenceCensus, admitted *MySQLCandidateStartAdmission) {
			admitted.AdmittedAt = time.Now().UTC()
		}},
		{name: "running candidate read after old Start window", change: func(_ *censusDocker, _ *mySQLFenceCensus, admitted *MySQLCandidateStartAdmission) {
			admitted.Intent.Attempt.Deadline = admitted.AdmittedAt.Add(2 * time.Second)
		}},
		{name: "Docker start outside old Start window", wantFail: true, change: func(_ *censusDocker, _ *mySQLFenceCensus, admitted *MySQLCandidateStartAdmission) {
			admitted.Intent.Attempt.Deadline = admitted.AdmittedAt.Add(time.Second)
		}},
		{name: "original action still unstarted", wantFail: true, change: func(daemon *censusDocker, _ *mySQLFenceCensus, _ *MySQLCandidateStartAdmission) {
			daemon.container.State = &container.State{
				Status: container.StateCreated, StartedAt: "0001-01-01T00:00:00Z", FinishedAt: "0001-01-01T00:00:00Z",
			}
			daemon.containers[daemon.container.ID] = daemon.container
		}},
		{name: "another endpoint joined", wantFail: true, change: func(daemon *censusDocker, _ *mySQLFenceCensus, _ *MySQLCandidateStartAdmission) {
			daemon.joinConsumer("f", "b", "10.93.1.4")
		}},
		{name: "reviewed application peer", change: func(daemon *censusDocker, census *mySQLFenceCensus, _ *MySQLCandidateStartAdmission) {
			owner := executionplan.MySQLFenceConsumer{AttachID: ids.New(ids.KindAttach), TenantID: ids.New(ids.KindTenant),
				ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService)}
			census.direct.mysqlConsumers = []executionplan.MySQLFenceConsumer{owner}
			id := daemon.joinConsumer("f", "b", "10.93.1.4")
			peer := daemon.containers[id]
			peer.State.Running = true
			peer.Config.Labels = map[string]string{
				"com.groundplane.managed": "true", "com.groundplane.kind": "service",
				"com.groundplane.tenant-id": owner.TenantID, "com.groundplane.project-id": owner.ProjectID,
				"com.groundplane.environment-id": owner.EnvironmentID, "com.groundplane.service-id": owner.ServiceID,
				"com.docker.compose.project": "gp-" + strings.ToLower(owner.EnvironmentID), "com.docker.compose.oneoff": "False",
			}
			daemon.containers[id] = peer
		}},
		{name: "candidate restarted", wantFail: true, change: func(daemon *censusDocker, _ *mySQLFenceCensus, _ *MySQLCandidateStartAdmission) {
			daemon.container.RestartCount = 1
			daemon.containers[daemon.container.ID] = daemon.container
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, census := mySQLAbsenceCensusFixture(t)
			started := time.Now().UTC().Add(-time.Minute)
			daemon.container.State = &container.State{
				Status: container.StateRunning, Running: true, Pid: 42,
				StartedAt: started.Format(time.RFC3339Nano), FinishedAt: "0001-01-01T00:00:00Z",
			}
			attachToNetwork(&daemon.consumer, &daemon.container, strings.Repeat("a", 64), "10.93.1.2")
			daemon.container.NetworkSettings.Networks[daemon.consumer.Name].Aliases = []string{
				backingendpoint.New(census.target.ServiceID),
			}
			daemon.containers[daemon.container.ID] = daemon.container
			admitted := MySQLCandidateStartAdmission{
				AdmittedAt: started.Add(-time.Second),
				Intent: MySQLCandidateStartIntent{
					Attempt:   workexecution.Attempt{Deadline: time.Now().UTC().Add(time.Hour)},
					Candidate: executionplan.MySQLFinalDataObservation{ConsumerDockerID: daemon.consumer.ID},
				},
			}
			if trial.change != nil {
				trial.change(daemon, &census, &admitted)
			}
			census.binding.ConsumerNetwork = daemon.consumer.Name
			observed, err := executor.readMySQLStartedCandidate(
				t.Context(),
				MySQLFinalDataInput{},
				executionplan.MySQLFenceObservation{},
				census,
				nil,
				mysqlRunningCandidateExpectation{
					prepared: admitted.Intent.Candidate, notBefore: admitted.AdmittedAt, deadline: admitted.Intent.Attempt.Deadline,
				},
				func(context.Context) error { return nil },
			)
			if !trial.wantFail {
				if err != nil || observed.StartedAt != started || observed.Address != "10.93.1.2" {
					t.Fatalf("the exact committed generation did not become the sole candidate: %+v %v", observed, err)
				}
			} else if err == nil || !observed.StartedAt.IsZero() {
				t.Fatal("foreign, already restarted or stale generation was accepted")
			}
		})
	}
}
