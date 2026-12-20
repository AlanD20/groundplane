package backupartifact

import "github.com/AlanD20/groundplane/internal/common/backupobject"

// MatchesInstanceRead confines a scoped object client to the complete immutable
// object selected for this Restore, including its provider version or ETag.
func (authority *RestoreAuthority) MatchesInstanceRead(object backupobject.Object) bool {
	if authority == nil || (authority.instance == nil && authority.logicalEncryption == nil) {
		return false
	}
	expectedEra, receivedEra := authority.object.Artifact.KeyEra, object.Artifact.KeyEra
	if expectedEra != nil && receivedEra != nil {
		if *expectedEra != *receivedEra {
			return false
		}
		object.Artifact.KeyEra = expectedEra
	}
	return object == authority.object
}
