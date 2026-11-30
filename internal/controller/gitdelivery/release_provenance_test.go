package gitdelivery

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestReleaseGitProvenanceRequiresTheVerifiedNativeReceipt(t *testing.T) {
	ctx := t.Context()
	service, binding, _ := testService(t, &testReleases{
		fetchID: ids.New(ids.KindTask), deployID: ids.New(ids.KindTask),
	})
	started, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "initial"})
	if err != nil {
		t.Fatal(err)
	}
	// The first dispatch loses its response. Recovery finds the existing GitHub Run.
	if _, err := service.Advance(ctx, started.ID); !errs.IsRetryable(err) {
		t.Fatalf("lost dispatch response = %v", err)
	}
	for _, expected := range []Phase{Building, AwaitingApproval} {
		run, err := service.Advance(ctx, started.ID)
		if err != nil || run.Phase != expected {
			t.Fatalf("advance to %s: got %s, %v", expected, run.Phase, err)
		}
	}
	if _, err := service.Approve(ctx, binding.ServiceID, started.ID); err != nil {
		t.Fatal(err)
	}
	var settled Run
	for _, expected := range []Phase{Fetching, DeployPending, Deploying, Succeeded} {
		settled, err = service.Advance(ctx, started.ID)
		if err != nil || settled.Phase != expected {
			t.Fatalf("advance to %s: got %s, %v", expected, settled.Phase, err)
		}
	}

	// The historical provenance does not depend on the user's current Git binding.
	transaction, err := service.repository.store.Transact(ctx, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationDelete, Key: bindingKey(binding.ServiceID)},
	})
	if err != nil || !transaction.Succeeded {
		t.Fatalf("delete fixture binding: %v", err)
	}
	intent := releaseIntentForGitReceipt(settled)
	got, err := service.ReadReleaseProvenance(ctx, intent, transaction.Revision)
	if err != nil || got == nil || got.RunID != settled.ID || got.Commit != settled.Commit ||
		got.ImageDigest != settled.ImageDigest || got.FetchTaskID != settled.FetchTaskID ||
		got.DeployTaskID != settled.DeployTaskID || got.GroupRunID != "" {
		t.Fatalf("historical Git provenance = %+v, %v", got, err)
	}

	for name, alter := range map[string]func(*release.Intent){
		"another release of the same image": func(i *release.Intent) { i.ID = ids.New(ids.KindDeployment) },
		"another native task":               func(i *release.Intent) { i.OriginatingTaskID = ids.New(ids.KindTask) },
		"another project":                   func(i *release.Intent) { i.Workspace.ProjectID = ids.New(ids.KindProject) },
		"another digest": func(i *release.Intent) {
			i.CandidateWorkload.RequestedReference = settled.ImageRepository() + "@sha256:" + strings.Repeat("f", 64)
		},
		"an unrecorded Git run": func(i *release.Intent) {
			i.CandidateWorkload.RequestedReference = ImageRepository(binding.Target, ids.New(ids.KindOperation)) +
				"@" + settled.ImageDigest
		},
	} {
		t.Run(name, func(t *testing.T) {
			unrelated := intent
			alter(&unrelated)
			got, err := service.ReadReleaseProvenance(t.Context(), unrelated, transaction.Revision)
			if got != nil || err != nil {
				t.Fatalf("unrelated source produced provenance: %+v, %v", got, err)
			}
		})
	}
}

func releaseIntentForGitReceipt(run Run) release.Intent {
	return release.Intent{
		ID: run.ReleaseID, ServiceID: run.Binding.ServiceID, EnvironmentID: run.Binding.EnvironmentID,
		OriginatingTaskID: run.DeployTaskID, OperationKind: release.OperationDeploy,
		Workspace: release.Workspace{
			Kind: release.WorkspaceTenant, TenantID: run.Binding.TenantID,
			ProjectID: run.Binding.ProjectID, EnvironmentID: run.Binding.EnvironmentID,
		},
		CandidateWorkload: release.WorkloadSeal{RequestedReference: run.ImageRepository() + "@" + run.ImageDigest},
	}
}
