package backingpostgresruntime

import "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"

// FromRestore publishes the same current authority used by PostgreSQL Backup
// and patch deployments. Provisioning and Release proofs remain distinct kinds.
func FromRestore(projection environmentprojection.EnvironmentComposeProjection) (Record, error) {
	if projection.BackingRuntime == nil || projection.BackingRuntime.Restore == nil {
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
		Restore:       source,
	}
	return record, Validate(record)
}
