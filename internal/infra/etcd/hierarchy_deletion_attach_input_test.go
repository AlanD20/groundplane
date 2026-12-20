package etcd

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachremoval"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestHierarchyAttachRemovalRequiresCapturedManagedPrimaryHost(t *testing.T) {
	host, otherHost := ids.New(ids.KindHost), ids.New(ids.KindHost)
	attachID := ids.New(ids.KindAttach)
	source := attachremoval.Input{SnapshotRevision: 20,
		Attach: attachments.Record{ID: attachID, CredentialAttachID: attachID, Status: core.AttachReady,
			BackingProjectID: ids.New(ids.KindProject), BackingEnvironmentID: ids.New(ids.KindEnvironment),
			BackingServiceID: ids.New(ids.KindService)},
		Backing: services.ServiceRecord{
			Desired: core.Service{Adapter: "postgres", Authentication: core.BackingAuthenticationUsernamePassword},
		},
	}
	item := workexecution.Item{Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host}}
	expected := []workexecution.Claim{{ScopeID: source.Attach.BackingServiceID},
		{ScopeID: source.Attach.BackingServiceID, HostID: host}}
	for _, capturedHost := range []string{"", host, otherHost} {
		captured := source
		if capturedHost != "" {
			primary := &agentpb.ManagedPostgresCommandPrimary{HostId: capturedHost,
				ProjectId: source.Attach.BackingProjectID, EnvironmentId: source.Attach.BackingEnvironmentID,
				ServiceId: ids.New(ids.KindService), ContainerId: strings.Repeat("a", 64),
				ImageId: "sha256:" + strings.Repeat("b", 64), PlanId: ids.New(ids.KindPlan), RenderGeneration: 2,
				StartedAt: timestamppb.New(time.Now().UTC())}
			var err error
			captured.ManagedPrimary, err = (proto.MarshalOptions{Deterministic: true}).Marshal(primary)
			if err != nil {
				t.Fatal(err)
			}
			captured.ManagedPrimaryRevision = 12
		}
		actual, err := hierarchyAttachClaims(item, captured)
		if capturedHost == otherHost {
			if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict || len(actual.Claims) != 0 {
				t.Fatalf("cross-host credential work was accepted or retargeted: %+v %v", actual.Placement, err)
			}
			continue
		}
		if err != nil || actual.Placement != item.Placement || !slices.Equal(actual.Claims, expected) {
			t.Fatalf("authorized credential work lost its original placement or claims: %+v %v", actual, err)
		}
	}
}
