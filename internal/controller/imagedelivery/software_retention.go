package imagedelivery

import (
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	preparation "github.com/AlanD20/groundplane/internal/infra/softwarepreparation"
)

func (retention imageRetention) retainMySQLShell(image mysql84protocol.ReleaseImage, reason string) {
	retention.retain(image.RepositoryDigest, reason)
	retention.retain(image.ConfigDigest, reason)
}

func (retention imageRetention) software(result preparation.Result, reason string) {
	if result.Controller != nil {
		retention.retain(result.Controller.Artifact.Reference, reason)
		retention.retain(result.Controller.Artifact.ConfigDigest, reason)
		if tool := result.Controller.MySQLShell; tool != (mysql84protocol.ReleaseImage{}) {
			retention.retainMySQLShell(tool, reason)
		}
	}
	if result.Agent != nil {
		retention.retain(result.Agent.Artifact.Reference, reason)
		retention.retain(result.Agent.Artifact.ConfigDigest, reason)
	}
}
