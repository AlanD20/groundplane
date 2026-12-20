package backup

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLShellSelectionSealsNativeImageOnAssignedProcess(t *testing.T) {
	const repository = "ghcr.io/test/mysql84-tools"
	manifest := "sha256:" + strings.Repeat("a", 64)
	config := "sha256:" + strings.Repeat("b", 64)
	index := mysql84protocol.ReleaseIndex{Schema: 1, Image: repository + "@sha256:" + strings.Repeat("e", 64),
		Images: []mysql84protocol.ReleaseImage{
			{Architecture: "amd64", RepositoryDigest: repository + "@sha256:" + strings.Repeat("c", 64),
				ConfigDigest: "sha256:" + strings.Repeat("d", 64)},
			{Architecture: "arm64", RepositoryDigest: repository + "@" + manifest, ConfigDigest: config},
		}}
	hostID, agentID := ids.New(ids.KindHost), ids.New(ids.KindAgent)
	binding := keyvalue.Condition{Key: hostbindings.HostKey(hostID), ModRevision: 7}
	executor := keyvalue.Condition{Key: "executor", ModRevision: 13}
	host := hostbindings.Snapshot{Binding: hostbindings.Binding{AgentID: agentID, HostID: hostID},
		ReadRevision: 15, Conditions: []keyvalue.Condition{binding}}
	assigned := hostplacement.Snapshot{
		Identity:          workexecution.Identity{AgentID: agentID, HostID: hostID},
		ProcessGeneration: [16]byte{4},
		Platform:          hostbindings.Platform{HostID: hostID, OS: "linux", Architecture: "arm64", Variant: "v8"},
		ReadRevision:      15,
		Conditions:        []keyvalue.Condition{binding, executor},
	}
	for _, test := range []struct {
		name, observed string
	}{
		{name: "native config identity", observed: config},
		{name: "native manifest identity", observed: manifest},
		{name: "other architecture identity", observed: index.Images[0].ConfigDigest},
	} {
		t.Run(test.name, func(t *testing.T) {
			images := &mysqlInstanceToolImages{observed: test.observed}
			tool, err := resolveMySQLReleaseTool(t.Context(), index, assigned, host, images)
			if images.agent != agentID || images.process != assigned.ProcessGeneration ||
				images.reference != index.Images[1].RepositoryDigest {
				t.Fatal("MySQL Shell resolution did not query the native digest on the assigned Agent process")
			}
			if test.observed == index.Images[0].ConfigDigest {
				if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict || tool.Pin.LocalImageID != "" {
					t.Fatalf("unexpected native image selected: %v", err)
				}
				return
			}
			if err != nil || tool.Pin.LocalImageID != test.observed || tool.Pin.HostID != hostID ||
				tool.Pin.Image != index.Images[1] || !slices.Equal(tool.Conditions, []keyvalue.Condition{binding, executor}) {
				t.Fatalf("native image or placement evidence was lost: %v", err)
			}
		})
	}
	for _, wrong := range []hostplacement.Snapshot{
		{Identity: assigned.Identity, Platform: assigned.Platform, ReadRevision: assigned.ReadRevision + 1},
		{Identity: workexecution.Identity{AgentID: ids.New(ids.KindAgent), HostID: hostID},
			Platform: assigned.Platform, ReadRevision: assigned.ReadRevision},
	} {
		images := &mysqlInstanceToolImages{observed: config}
		if _, err := resolveMySQLReleaseTool(t.Context(), index, wrong, host, images); err == nil ||
			images.agent != "" {
			t.Fatal("an altered Host snapshot reached the Agent image resolver")
		}
	}
}

type mysqlInstanceToolImages struct {
	observed  string
	agent     string
	reference string
	process   [16]byte
}

func (*mysqlInstanceToolImages) ResolveWorkloadImages(context.Context, string, []*agentpb.WorkloadImageSelector) (
	*agentpb.WorkloadImageResolutionResult, error,
) {
	return nil, errors.New("image query must be bound to the assigned Agent process")
}

func (images *mysqlInstanceToolImages) ResolveWorkloadImagesForProcess(_ context.Context,
	agentID string, process [16]byte, selectors []*agentpb.WorkloadImageSelector,
) (*agentpb.WorkloadImageResolutionResult, error) {
	images.agent, images.process, images.reference = agentID, process, selectors[0].GetRequestedReference()
	return &agentpb.WorkloadImageResolutionResult{
		RequestId: "1234567890abcdef1234567890abcdef",
		Outcome: &agentpb.WorkloadImageResolutionResult_Success{Success: &agentpb.WorkloadImageResolutions{
			Resolutions: []*agentpb.WorkloadImageResolution{{Selector: selectors[0], LocalImageId: images.observed}},
		}},
	}, nil
}
