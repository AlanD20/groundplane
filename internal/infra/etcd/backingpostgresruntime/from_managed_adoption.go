package backingpostgresruntime

import (
	"bytes"

	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func FromManagedAdoption(projection environmentprojection.EnvironmentComposeProjection) (Record, error) {
	if projection.BackingRuntime == nil || projection.BackingRuntime.ManagedAdoption == nil {
		return Record{}, invalid()
	}
	source := environmentprojection.CloneBackingRuntimeReceipt(projection.BackingRuntime)
	_, workload, err := environmentprojection.SelectBackingRuntime(projection, source.ServiceID)
	if err != nil {
		return Record{}, err
	}
	record := Record{EnvironmentID: projection.EnvironmentID, ServiceID: source.ServiceID,
		Artifact: bytes.Clone(projection.ComposeArtifact), LocalImageID: source.LocalImageID,
		ToolsImage: workload.GetPostgresToolsImage(), CatalogSHA256: source.ManagedReleaseSHA256, ManagedAdoption: source}
	return record, Validate(record)
}
