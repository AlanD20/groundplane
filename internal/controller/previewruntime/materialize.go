package previewruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type Values interface {
	ResolveTaskMaterializationSource(context.Context, string, taskmaterialization.Source) ([]byte, error)
}

type Materializer struct {
	store  gitpreviewpolicy.Reader
	values Values
}

func NewMaterializer(store gitpreviewpolicy.Reader, values Values) (*Materializer, error) {
	if store == nil || values == nil {
		return nil, unapprovedEntry()
	}
	return &Materializer{store: store, values: values}, nil
}

// Prepare receives only an accepted native Release with Preview forward
// proof. Resolved bytes exist only long enough to compute the Agent's content
// verification metadata. The stored file source contains encrypted references.
func (materializer *Materializer) Prepare(ctx context.Context, work workqueue.View,
	projection environmentprojection.EnvironmentComposeProjection, forward []keyvalue.Condition,
) ([]taskmaterialization.Record, error) {
	task, item := work.Task.Task, work.Item.Item
	if task.Action != workexecution.ActionDeploy || item.Operation != workexecution.Release || len(forward) == 0 ||
		projection.EnvironmentID != task.Scope.EnvironmentID || len(projection.DesiredServices) != 1 ||
		projection.DesiredServices[0].EnvironmentID != projection.EnvironmentID ||
		projection.DesiredServices[0].Desired.ID != item.TargetID || projection.DesiredServices[0].Desired.Name != ServiceName {
		return nil, unapprovedEntry()
	}
	policy, err := gitpreviewpolicy.ReadApprovedRuntimeSecrets(
		ctx,
		materializer.store,
		task.Scope.ProjectID,
		work.ReadRevision,
		forward,
	)
	if err != nil {
		return nil, err
	}
	if policy.Policy.TenantID != task.Scope.TenantID {
		return nil, unapprovedEntry()
	}
	entries, guards, err := Capture(ctx, materializer.store, projection.EnvironmentID, work.ReadRevision,
		projection.Entries, policy.Policy.ApprovedRuntimeSecretNames())
	if err != nil {
		return nil, err
	}
	for _, guard := range guards {
		if !slices.Contains(forward, guard) {
			return nil, unapprovedEntry()
		}
	}
	if len(entries) == 0 {
		return nil, nil
	}
	environment, err := materializer.prepareFile(ctx, work, projection.RenderGeneration,
		environmentfile.EnvFileName(projection.EnvironmentID), "", "", nil)
	if err != nil {
		return nil, err
	}
	service, err := materializer.prepareFile(ctx, work, projection.RenderGeneration,
		environmentfile.ServiceEnvFileName(projection.EnvironmentID, ServiceName), item.TargetID, ServiceName, entries)
	if err != nil {
		return nil, err
	}
	return []taskmaterialization.Record{environment, service}, nil
}

func (materializer *Materializer) prepareFile(ctx context.Context, work workqueue.View, generation uint64,
	destination, serviceID, serviceName string, entries []taskmaterialization.GeneratedEnvironmentEntryReference,
) (taskmaterialization.Record, error) {
	task, item := work.Task.Task, work.Item.Item
	source := taskmaterialization.Source{Kind: taskmaterialization.SourceGeneratedEnvironment,
		GeneratedEnvironment: &taskmaterialization.GeneratedEnvironmentValueReference{
			FormatVersion: 1,
			Values:        entries,
		}}
	content, err := materializer.values.ResolveTaskMaterializationSource(ctx, task.Scope.EnvironmentID, source)
	defer clear(content)
	if err != nil {
		return taskmaterialization.Record{}, err
	}
	digest := sha256.Sum256(content)
	file := taskmaterialization.Record{
		StepID:            ids.DeriveAt(ids.KindStep, task.CreatedAt, item.ID, "preview-file-step/"+destination),
		MaterializationID: ids.DeriveAt(ids.KindConfig, task.CreatedAt, item.ID, "preview-file/"+destination),
		EnvironmentID:     task.Scope.EnvironmentID, Destination: destination, ServiceID: serviceID, ServiceName: serviceName,
		OutputKind: taskmaterialization.OutputGeneratedEnvironment, Mode: uint32(entrymaterialization.ModePrivate),
		Length: uint64(len(content)), SHA256: hex.EncodeToString(digest[:]), Source: source,
	}
	if err := taskmaterialization.ValidateRecord(file, generation); err != nil {
		return taskmaterialization.Record{}, err
	}
	return file, nil
}
