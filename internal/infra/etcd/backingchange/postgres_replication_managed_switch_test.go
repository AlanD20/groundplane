package backingchange

import (
	"bytes"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresReplicationSwitchRequiresTheVerifiedServingRuntime(t *testing.T) {
	plan, candidateInput := testInput("8"), testInput("7")
	volume := ids.New(ids.KindVolume)
	upstreamID := ids.New(ids.KindNetwork)
	network, err := networkname.New(upstreamID)
	if err != nil {
		t.Fatal(err)
	}
	image := bytes.Repeat([]byte{9}, 32)
	candidate := executionplan.DormantBackingCandidate{
		Input: candidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("3", 64),
		LocalImageID: "sha256:" + hex.EncodeToString(image), ConfigSHA256: [32]byte{4},
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	authority := change.ManagedEndpointAuthority{Plan: plan, CandidateInput: candidateInput, CandidateVolumeID: volume,
		CandidateServiceID: ids.New(
			ids.KindService,
		), CandidateComposeName: "serving-candidate", CandidateRenderGeneration: 4,
		ConsumerEndpointID: strings.Repeat(
			"2",
			64,
		), UpstreamNetwork: change.ManagedEndpointNetwork{ID: upstreamID, DockerID: strings.Repeat("8", 64)},
		Transition: backingendpoint.ManagedTransition{
			After: backingendpoint.ManagedRoute{Generation: 11, Upstream: netip.MustParseAddr("10.2.3.4")},
		},
		Proxy: change.ManagedEndpointProxy{ContainerID: strings.Repeat("4", 64)}}
	runtime := &agentpb.BackingInstanceRuntime{
		RenderGeneration:   authority.CandidateRenderGeneration,
		LocalImageIdSha256: image,
		Compose: &agentpb.ComposeArtifact{ArtifactId: candidate.ArtifactID, Services: []*agentpb.ComposeService{{
			ServiceId: authority.CandidateServiceID, ComposeName: authority.CandidateComposeName,
		}}},
	}
	active := PreparedPostgresReplicationEnableCandidate{ReplayRevision: 20,
		Receipt: change.Receipt{
			Effect:   change.Effect{Plan: plan, Step: change.EnableCandidate},
			Observed: generation,
			Proof:    testInput("6"),
		},
		Created: executionplan.PostgresReplicationServingCreated{Candidate: candidate},
		Started: executionplan.PostgresReplicationServingStarted{
			StartedAt:  time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC),
			Network:    network,
			NetworkID:  authority.UpstreamNetwork.DockerID,
			EndpointID: strings.Repeat("5", 64),
			Address:    authority.Transition.After.Upstream,
		},
	}
	effect := change.Effect{Plan: plan, Step: change.SwitchEndpoint, Sequence: 5, After: active.Receipt.Proof,
		Target: generation, EndpointEpoch: authority.Transition.After.Generation}
	if err := validateManagedPostgresReplicationSwitch(active, runtime, authority, effect); err != nil {
		t.Fatalf("exact committed serving generation was rejected: %v", err)
	}
	for _, trial := range []struct {
		name   string
		mutate func(*PreparedPostgresReplicationEnableCandidate, *agentpb.BackingInstanceRuntime, *change.Effect)
	}{
		{"uncommitted EnableCandidate", func(active *PreparedPostgresReplicationEnableCandidate, _ *agentpb.BackingInstanceRuntime, _ *change.Effect) {
			active.ReplayRevision = 0
		}},
		{"changed enabled runtime", func(_ *PreparedPostgresReplicationEnableCandidate, _ *agentpb.BackingInstanceRuntime, target *change.Effect) {
			target.Target.Runtime = testInput("5")
		}},
		{"wrong upstream IP", func(active *PreparedPostgresReplicationEnableCandidate, _ *agentpb.BackingInstanceRuntime, _ *change.Effect) {
			active.Started.Address = netip.MustParseAddr("10.2.3.5")
		}},
		{"wrong Docker bridge", func(active *PreparedPostgresReplicationEnableCandidate, _ *agentpb.BackingInstanceRuntime, _ *change.Effect) {
			active.Started.NetworkID = strings.Repeat("1", 64)
		}},
		{"consumer endpoint", func(active *PreparedPostgresReplicationEnableCandidate, _ *agentpb.BackingInstanceRuntime, _ *change.Effect) {
			active.Started.EndpointID = authority.ConsumerEndpointID
		}},
		{"different protected artifact", func(_ *PreparedPostgresReplicationEnableCandidate, runtime *agentpb.BackingInstanceRuntime, _ *change.Effect) {
			runtime.Compose.ArtifactId = ids.New(ids.KindConfig)
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed, changedRuntime, changedEffect := active, proto.CloneOf(runtime), effect
			trial.mutate(&changed, changedRuntime, &changedEffect)
			if err := validateManagedPostgresReplicationSwitch(changed, changedRuntime, authority, changedEffect); err == nil {
				t.Fatal("foreign private upstream or runtime received endpoint switch authority")
			}
		})
	}
}
