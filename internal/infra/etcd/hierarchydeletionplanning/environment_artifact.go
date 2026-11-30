package hierarchydeletionplanning

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// The projection describes the authored workload. Once deployed, the
// acknowledged runtime owns its Docker identities, including the proxy and
// retained slots. Capture both sources at the deletion snapshot so Retry
// cannot pick up a different workload.
func (repository *Planner) captureEnvironmentRemovalArtifact(
	ctx context.Context,
	revision int64,
	hostID string,
	projection keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection],
) ([]byte, error) {
	record := projection.Record
	if len(record.ComposeArtifact) == 0 || len(record.DesiredServices) == 0 {
		return record.ComposeArtifact, nil
	}
	var captured []*agentpb.ComposeArtifact
	for begin := 0; begin < len(record.DesiredServices); begin += 32 {
		desired := record.DesiredServices[begin:min(begin+32, len(record.DesiredServices))]
		keys := make([]string, len(desired))
		for i, service := range desired {
			keys[i] = serviceruntimerecord.Key(service.Desired.ID)
		}
		read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
		if err != nil {
			return nil, err
		}
		runtimes, err := capturedRemovalRuntimes(read, keys, revision, record.EnvironmentID, hostID)
		if read != nil {
			keyvalue.ClearValues(read.Values)
		}
		if err != nil {
			return nil, err
		}
		captured = append(captured, runtimes...)
	}
	if len(captured) == 0 {
		return record.ComposeArtifact, nil
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(record.EnvironmentID, record.ComposeArtifact)
	if err != nil {
		return nil, err
	}
	runtimeServices := make(map[string]bool)
	var services []*agentpb.ComposeService
	for _, runtime := range captured {
		if runtime.GetAuthorizedVolumeDir() != artifact.GetAuthorizedVolumeDir() {
			return nil, hierarchydeletion.CorruptHierarchyDeletion()
		}
		for _, service := range runtime.GetServices() {
			runtimeServices[service.GetServiceId()] = true
			services = append(services, service)
		}
	}
	artifact.Services = append(slices.DeleteFunc(artifact.Services, func(service *agentpb.ComposeService) bool {
		return runtimeServices[service.GetServiceId()]
	}), services...)
	return (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
}

func capturedRemovalRuntimes(
	read *keyvalue.GetManyResult,
	keys []string,
	revision int64,
	environmentID, hostID string,
) ([]*agentpb.ComposeArtifact, error) {
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, hierarchydeletion.CorruptHierarchyDeletion()
	}
	var captured []*agentpb.ComposeArtifact
	for i, value := range read.Values {
		if value == nil {
			continue
		}
		source, err := releases.DecodeReleaseRecord[serviceruntimerecord.Record](
			value.Value,
			"service-acknowledged-runtime",
		)
		if err != nil || value.Key != keys[i] || source.EnvironmentID != environmentID ||
			serviceruntimerecord.Key(
				source.Runtime.ServiceID,
			) != keys[i] || serviceruntimerecord.Validate(source) != nil {
			return nil, hierarchydeletion.CorruptHierarchyDeletion()
		}
		if source.Source.Executor.HostID != hostID {
			return nil, errs.New(
				errs.KindResourceInUse,
				"Environment has an acknowledged Service runtime on another Host",
			)
		}
		for _, raw := range [][]byte{source.Runtime.CurrentArtifact, source.Runtime.RetainedPriorArtifact} {
			if len(raw) == 0 {
				continue
			}
			runtime, err := executionplan.OpenNativePredecessorArtifact(source.EnvironmentID, raw)
			if err != nil {
				return nil, hierarchydeletion.CorruptHierarchyDeletion()
			}
			captured = append(captured, runtime)
		}
	}
	return captured, nil
}
