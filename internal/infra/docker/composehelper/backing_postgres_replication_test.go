package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresNativeReplicationRejectsAThirdNetworkEndpoint(t *testing.T) {
	input, _ := replicationProofFixture(t)
	input.Source.EndpointID, input.Candidate.EndpointID = strings.Repeat("c", 64), strings.Repeat("d", 64)
	input.NetworkID = strings.Repeat("e", 64)
	network := "gp_net_" + ids.New(ids.KindNetwork)
	endpoints := map[string]map[string]string{
		input.Source.Target.ContainerID:    {"EndpointID": input.Source.EndpointID, "IPv4Address": "10.52.0.2/24"},
		input.Candidate.Target.ContainerID: {"EndpointID": input.Candidate.EndpointID, "IPv4Address": "10.52.0.3/24"},
	}
	networkInspect := map[string]any{
		"ID":         input.NetworkID,
		"Name":       network,
		"Internal":   true,
		"Driver":     "bridge",
		"Containers": endpoints,
		"Options":    map[string]string{postgresPrivateBridgeGatewayMode: "isolated"},
		"Labels": map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "network",
			"com.groundplane.project-id": input.Plan.BackingProject, "com.groundplane.environment-id": input.Plan.Environment},
	}
	validate := func() error {
		t.Helper()
		wire, err := json.Marshal(networkInspect)
		if err != nil {
			t.Fatal(err)
		}
		return validatePostgresReplicationNetwork(wire, input, network, false)
	}
	if err := validate(); err != nil {
		t.Fatal(err)
	}
	delete(networkInspect, "Options")
	if err := validate(); err == nil {
		t.Fatal("replication probe trusted a bridge with a host gateway")
	}
	networkInspect["Options"] = map[string]string{postgresPrivateBridgeGatewayMode: "isolated"}
	endpoints[strings.Repeat("f", 64)] = map[string]string{
		"IPv4Address": "10.52.0.4/24",
		"EndpointID":  strings.Repeat("7", 64),
	}
	if err := validate(); err == nil {
		t.Fatal("replication probe trusted an additional bridge occupant")
	}
	delete(endpoints, strings.Repeat("f", 64))
	endpoints[input.Candidate.Target.ContainerID]["EndpointID"] = strings.Repeat("7", 64)
	if err := validate(); err == nil {
		t.Fatal("replication probe trusted a replacement endpoint")
	}
}

func TestPostgresNativeReplicationProofUsesExactWALAndSender(t *testing.T) {
	input, fence := replicationProofFixture(t)
	tests := []struct {
		name        string
		source      string
		candidate   string
		replay      string
		lastSender  string
		floor       string
		unavailable bool
		writerFound bool
		ok          bool
	}{
		{name: "accepts the exact cutoff even when source WAL has since advanced", ok: true},
		{
			name:   "rejects streamed bytes that have not replayed through cutoff",
			replay: "16.12|t|not paused|streaming|3|0/68|0/63|10.52.0.2|5432|gp_replay\n",
		},
		{name: "rejects a clone on a different WAL timeline", candidate: "82716354|4|0/69|\n"},
		{name: "rejects a different source lineage", source: "82716357|3|0/69|\n"},
		{name: "rejects source WAL behind the agreed floor", floor: "0/70"},
		{
			name:   "rejects the receiver of another sender",
			replay: "16.12|t|not paused|streaming|3|0/68|0/64|10.52.0.4|5432|gp_replay\n",
		},
		{
			name:       "rejects a sender socket that changed during inspection",
			lastSender: "7|48801|10.52.0.3|gp_replay|streaming\n",
		},
		{name: "rejects changed writer fence on second attestation", unavailable: true},
		{name: "rejects writer visible after reading the WAL position", writerFound: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := input
			attestations, senderReads, censusReads := 0, 0, 0
			readiness := func() error {
				attestations++
				if test.unavailable && attestations == 2 {
					return errors.New("writer fence changed")
				}
				return nil
			}
			query := func(_ context.Context, id string, kind replicationQuery) ([]byte, error) {
				result := ""
				switch {
				case id == input.Source.Target.ContainerID && kind == replicationWriterCensus:
					result = "t\n"
				case id == input.Source.Target.ContainerID && kind == replicationPrimary:
					result = "16.13 (Alpine)|f|0/64\n"
				case id == input.Source.Target.ContainerID && kind == replicationIdentify:
					result = "82716354|3|0/64|\n"
				default:
					t.Fatalf("unexpected cutoff query: %s %d", id, kind)
				}
				return []byte(result), nil
			}
			cutoff, ref, err := readPostgresReplicationProof(t.Context(), input, backingchange.FenceOriginal,
				ids.New(ids.KindPlan), fence, nil, func() error { return nil }, query)
			if err != nil {
				t.Fatal(err)
			}
			input.Cutover, err = input.Cutover.Acknowledge(input.Plan, backingchange.Receipt{
				Effect: *input.Cutover.Pending, Observed: input.Source.Generation, Proof: fence, FinalCommit: ref,
			})
			if err != nil {
				t.Fatal(err)
			}
			input.Cutover, err = input.Cutover.Begin(input.Plan)
			if err != nil {
				t.Fatal(err)
			}
			if test.floor != "" {
				input.SourceFloor.SystemID, input.SourceFloor.Timeline, input.SourceFloor.FlushLSN = "82716354", 3, test.floor
			}
			query = func(_ context.Context, id string, kind replicationQuery) ([]byte, error) {
				switch {
				case id == input.Source.Target.ContainerID && kind == replicationWriterCensus:
					censusReads++
					if censusReads == 2 && test.writerFound {
						return []byte("f\n"), nil
					}
					return []byte("t\n"), nil
				case id == input.Source.Target.ContainerID && kind == replicationPrimary:
					return []byte("16.13|f|0/69\n"), nil
				case id == input.Source.Target.ContainerID && kind == replicationIdentify:
					return []byte(replicationTestValue(test.source, "82716354|3|0/69|\n")), nil
				case id == input.Source.Target.ContainerID && kind == replicationSender:
					senderReads++
					if senderReads == 2 && test.lastSender != "" {
						return []byte(test.lastSender), nil
					}
					return []byte("7|48800|10.52.0.3|gp_replay|streaming\n"), nil
				case id == input.Candidate.Target.ContainerID && kind == replicationIdentify:
					return []byte(replicationTestValue(test.candidate, "82716354|3|0/69|\n")), nil
				case id == input.Candidate.Target.ContainerID && kind == replicationReplay:
					return []byte(
						replicationTestValue(
							test.replay,
							"16.12|t|not paused|streaming|3|0/68|0/64|10.52.0.2|5432|gp_replay\n",
						),
					), nil
				}
				return nil, errors.New("unexpected replay query")
			}
			proof, acknowledged, err := readPostgresReplicationProof(t.Context(), input, backingchange.VerifyFinalData,
				ids.New(ids.KindPlan), fence, cutoff, readiness, query)
			if test.ok &&
				(err != nil || len(proof) == 0 || acknowledged.Validate() != nil || attestations != 2 || senderReads != 2 || censusReads != 2) ||
				!test.ok && (err == nil || len(proof) != 0 || acknowledged.ID != "") {
				t.Fatalf("WAL proof crossed its gate: %s, %+v, %v", proof, acknowledged, err)
			}
		})
	}
}

func replicationTestValue(override, baseline string) string {
	if override != "" {
		return override
	}
	return baseline
}

func TestPostgresNativeReplicationCutoffWaitsForFixedInsertionBoundary(t *testing.T) {
	input, _ := replicationProofFixture(t)
	primaryReads, identifyReads := 0, 0
	source, _, err := observePostgresReplication(
		t.Context(),
		input,
		func(_ context.Context, id string, kind replicationQuery) ([]byte, error) {
			if id != input.Source.Target.ContainerID {
				t.Fatal("WAL cutoff read a different container")
			}
			switch kind {
			case replicationPrimary:
				primaryReads++
				return []byte("16.13|f|0/64\n"), nil
			case replicationIdentify:
				identifyReads++
				if identifyReads == 1 {
					return []byte("82716354|3|0/61|\n"), nil
				}
				return []byte("82716354|3|0/64|\n"), nil
			default:
				return nil, errors.New("unexpected WAL cutoff query")
			}
		},
		backingchange.FenceOriginal,
	)
	if err != nil || source.Identity.FlushLSN != "0/64" || primaryReads != 1 || identifyReads != 2 {
		t.Fatalf("fixed cutoff was not observed after asynchronous flush: %+v %v", source, err)
	}
}

func replicationProofFixture(t *testing.T) (postgresReplicationPair, workexecution.Input) {
	t.Helper()
	reference := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	}
	original := reference()
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Mode: backingchange.Direct, Operation: backingchange.ChangeRuntime, Maintenance: true,
		PriorRuntime: &original, PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: reference(), Consumers: reference()}
	ref, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := plan.NewCutover(ref)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	candidate := backingchange.RuntimeGeneration{Runtime: reference(), VolumeID: plan.CandidateVolume}
	progress, err = progress.Acknowledge(
		plan,
		backingchange.Receipt{Effect: *progress.Pending, Observed: candidate, Proof: reference()},
	)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	return postgresReplicationPair{Plan: plan, Cutover: progress, Slot: "gp_replay",
		SourceFloor: postgres16protocol.ReplicationIdentity{SystemID: "82716354", Timeline: 3, FlushLSN: "0/60"},
		Source: PostgresReplicationRuntime{
			Generation: progress.Pending.Target,
			Address:    netip.MustParseAddr("10.52.0.2"),
			Target:     backingchange.FenceTarget{ContainerID: strings.Repeat("a", 64)},
		},
		Candidate: PostgresReplicationRuntime{Generation: candidate, Address: netip.MustParseAddr("10.52.0.3"),
			Target: backingchange.FenceTarget{ContainerID: strings.Repeat("b", 64)}},
	}, reference()
}
