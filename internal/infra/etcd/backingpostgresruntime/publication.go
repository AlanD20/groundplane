package backingpostgresruntime

import (
	"context"

	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// The database and its backup authority advance in the same verified terminal
// transaction. Ordinary Services do not consume the Backing record.
type RuntimeReader interface {
	GetMany(context.Context, etcdstore.GetManyRequest) (*etcdstore.GetManyResult, error)
}

func PrepareAcknowledgement(ctx context.Context, storage RuntimeReader,
	runtime serviceruntimerecord.Record, revision int64,
) ([]etcdstore.Condition, []etcdstore.Mutation, error) {
	if serviceruntimerecord.Validate(runtime) != nil {
		return nil, nil, releases.CorruptReleaseRecord()
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(runtime.Runtime.CurrentArtifact, artifact) != nil {
		return nil, nil, releases.CorruptReleaseRecord()
	}
	managed := false
	for _, workload := range artifact.Services {
		managed = managed ||
			workload.GetServiceId() == runtime.Runtime.ServiceID && workload.GetPostgresToolsImage() != ""
	}
	if !managed {
		return nil, nil, nil
	}
	key := Key(runtime.EnvironmentID, runtime.Runtime.ServiceID)
	read, err := storage.GetMany(ctx, etcdstore.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return nil, nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 || read.Values[0] == nil {
		return nil, nil, releases.CorruptReleaseRecord()
	}
	defer etcdstore.ClearValues(read.Values)
	row := read.Values[0]
	if row.Key != key || row.ModRevision <= 0 || row.ModRevision > revision {
		return nil, nil, releases.CorruptReleaseRecord()
	}
	prior, err := Decode(row.Value)
	if err != nil {
		return nil, nil, err
	}
	defer clear(prior.Artifact)
	next, err := FromDeployment(prior, runtime)
	if err != nil {
		return nil, nil, err
	}
	encoded, err := Encode(next)
	if err != nil {
		return nil, nil, err
	}
	return []etcdstore.Condition{{Key: key, ModRevision: row.ModRevision}},
		[]etcdstore.Mutation{{Type: etcdstore.MutationPut, Key: key, Value: encoded}}, nil
}
