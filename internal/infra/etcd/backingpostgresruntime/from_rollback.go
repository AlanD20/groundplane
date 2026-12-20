package backingpostgresruntime

import "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"

// FromRollback publishes a new native rollback observation with the exact
// retained artifact. Subsequent Backup and Deploy read this serving record.
func FromRollback(projection environmentprojection.EnvironmentComposeProjection) (Record, error) {
	if projection.BackingRuntime == nil || projection.BackingRuntime.Rollback == nil {
		return Record{}, invalid()
	}
	source := environmentprojection.CloneBackingRuntimeReceipt(projection.BackingRuntime)
	_, workload, err := environmentprojection.SelectBackingRuntime(projection, source.ServiceID)
	if err != nil {
		return Record{}, err
	}
	record := Record{
		EnvironmentID: projection.EnvironmentID,
		ServiceID:     source.ServiceID,
		Artifact:      append([]byte(nil), projection.ComposeArtifact...),
		LocalImageID:  source.LocalImageID,
		ToolsImage:    workload.GetPostgresToolsImage(),
		CatalogSHA256: source.ManagedReleaseSHA256,
		Rollback:      source,
	}
	return record, Validate(record)
}
