package backingpostgresruntime

import (
	"bytes"

	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

// FromRuntimeChange publishes the verified replacement as the standard
// current PostgreSQL runtime used by backup and deployment readers.
func FromRuntimeChange(compiled environmentprojection.EnvironmentComposeProjection) (Record, error) {
	if compiled.BackingRuntime == nil || compiled.BackingRuntime.RuntimeChange == nil {
		return Record{}, invalid()
	}
	source := environmentprojection.CloneBackingRuntimeReceipt(compiled.BackingRuntime)
	_, workload, err := environmentprojection.SelectBackingRuntime(compiled, source.ServiceID)
	if err != nil {
		return Record{}, err
	}
	record := Record{
		EnvironmentID: compiled.EnvironmentID,
		ServiceID:     source.ServiceID,
		Artifact:      bytes.Clone(compiled.ComposeArtifact),
		LocalImageID:  source.LocalImageID,
		ToolsImage:    workload.GetPostgresToolsImage(),
		CatalogSHA256: source.ManagedReleaseSHA256,
		RuntimeChange: source,
	}
	return record, Validate(record)
}
