package gitdelivery

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GroupAuthorityCoverage is a trusted startup declaration by the composer.
// Each field requires all mutations of that authority to join the same CAS
// that advances its scoped marker, including retirement and cleanup paths.
type GroupAuthorityCoverage struct {
	GitDelivery bool
	Connection  bool
	Runner      bool
	Environment bool
	NativeFetch bool
	Tombstones  bool
}

// ConfigureGroupAuthority accepts only the Controller identity returned to
// the current process by exclusive native registration. It never adopts the
// current persisted generation by reading it back.
func (service *Service) ConfigureGroupAuthority(writer workexecution.Identity, coverage GroupAuthorityCoverage) error {
	complete := coverage.GitDelivery && coverage.Connection && coverage.Runner && coverage.Environment &&
		coverage.NativeFetch && coverage.Tombstones
	if service == nil || !complete || writer.Executor != workexecution.Controller || writer.Validate() != nil ||
		!service.groupWriter.CompareAndSwap(nil, &writer) {
		return groupChanged()
	}
	return nil
}

func (service *Service) groupWriterAuthority(ctx context.Context, group GroupRun, at int64) (
	uint64, []keyvalue.Condition, error,
) {
	writer := service.groupWriter.Load()
	if writer == nil {
		return 0, nil, groupChanged()
	}
	key := workqueue.ExecutorKey(*writer)
	read, err := service.repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return 0, nil, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != 1 || read.Values[0] == nil {
		return 0, nil, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	record, err := workqueue.DecodeExecutor(value.Value)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > at ||
		record.Identity != *writer || !record.Ready {
		return 0, nil, groupChanged()
	}
	epochs, err := gitgroupauthority.ReadAt(ctx, service.repository.store, at,
		gitgroupauthority.Environment(group.Scope.EnvironmentID), gitgroupauthority.Tenant(group.Scope.TenantID))
	if err != nil {
		return 0, nil, err
	}
	return writer.Generation, append(epochs, condition(key, value.ModRevision)), nil
}
