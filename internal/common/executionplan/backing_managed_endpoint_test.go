package executionplan

import (
	"bytes"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"google.golang.org/protobuf/proto"
)

func TestManagedEndpointAssignmentReopensOnlyItsExactReviewedTopology(t *testing.T) {
	t.Parallel()
	retained, plan := directPredecessorFixture(t)
	_, prior, err := CaptureBackingInstancePredecessor(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		retained,
	)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &prior
	direct := plan
	plan.Mode, plan.Maintenance, plan.EndpointEpoch = backingchange.Managed, false, 5
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	authority := backingchange.ManagedEndpointAuthority{Plan: reference, HostID: retained.HostID,
		OriginalVolumeKey: "retained-data-immutable",
		Original:          backingchange.RuntimeGeneration{Runtime: *plan.PriorRuntime, VolumeID: plan.PriorVolume},
		CandidateInput:    plan.CandidateInput, CandidateVolumeID: plan.CandidateVolume,
		CandidateServiceID: ids.New(ids.KindService), CandidateComposeName: "candidate", CandidateRenderGeneration: 7,
		Proxy: backingchange.ManagedEndpointProxy{
			ContainerID: strings.Repeat("a", 64),
			ImageID:     "sha256:" + strings.Repeat("b", 64),
			ServiceID: ids.New(
				ids.KindService,
			),
			StartedAt:        time.Now().UTC(),
			ComposeName:      "proxy",
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 6,
		},
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       retained.ConsumerNetworkID,
			DockerID: strings.Repeat("d", 64),
		},
		ConsumerEndpointID: strings.Repeat("e", 64), ConsumerIP: netip.MustParseAddr("10.31.0.4"),
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("f", 64),
		},
		Transition: backingendpoint.ManagedTransition{ServiceID: plan.Service, Port: 5432,
			Before: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: 5,
				Upstream:   netip.MustParseAddr("10.31.1.3"),
			},
			After: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: 6,
				Upstream:   netip.MustParseAddr("10.31.1.4"),
			}},
	}
	raw, digest, err := CaptureManagedEndpointAuthority(plan, authority)
	if err != nil {
		t.Fatal(err)
	}
	if actual, _, err := OpenManagedEndpointAuthority(plan, retained.HostID, raw, digest); err != nil ||
		actual != authority {
		t.Fatalf("assignment changed the reviewed topology: %+v, %v", actual, err)
	}
	foreign := proto.CloneOf(digest)
	foreign.Sha256[0]++
	for _, trial := range []struct {
		name string
		open func() error
	}{
		{"substituted authority digest", func() error {
			_, _, err := OpenManagedEndpointAuthority(plan, retained.HostID, raw, foreign)
			return err
		}},
		{"substituted endpoint address", func() error {
			_, _, err := OpenManagedEndpointAuthority(plan, retained.HostID,
				bytes.Replace(raw, []byte(`"10.31.1.4"`), []byte(`"10.31.1.5"`), 1), digest)
			return err
		}},
		{"foreign assigned host", func() error {
			_, _, err := OpenManagedEndpointAuthority(plan, ids.New(ids.KindHost), raw, digest)
			return err
		}},
		{"injected into Direct plan", func() error {
			_, _, err := OpenManagedEndpointAuthority(direct, retained.HostID, raw, digest)
			return err
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			if err := trial.open(); err == nil {
				t.Fatal("foreign authority was accepted")
			}
		})
	}
}
