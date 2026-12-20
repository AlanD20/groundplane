package executionplan

import (
	"strings"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
)

// IsManagedPostgresGeneratedEnvironmentSource checks the canonical protected
// source. Adoption retains the Environment-wide source and replacement rebinds
// the acknowledged source to the candidate file.
func IsManagedPostgresGeneratedEnvironmentSource(record taskmaterialization.Record) bool {
	if record.OutputKind != taskmaterialization.OutputGeneratedEnvironment ||
		record.Source.Kind != taskmaterialization.SourceGeneratedEnvironment {
		return false
	}
	if record.ServiceID == "" {
		if record.ServiceName != "" {
			return false
		}
	} else if ids.Validate(ids.KindService, record.ServiceID) != nil ||
		record.ServiceName != "gp-db-instance-"+strings.ToLower(record.ServiceID) {
		return false
	}
	destination, err := entrymaterialization.GeneratedEnvDestination(record.EnvironmentID, record.ServiceName)
	return err == nil && record.Destination == destination
}
