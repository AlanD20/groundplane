package executionplan

import (
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

// BackingInstanceRestoreStagingIdentity selects the private download namespace
// of one Backing Change attempt. Recovery inventories carry the returned hash,
// so the Controller must index it from the exact grant before the Agent stages
// any bytes. Candidate engine files are owned by a different stage.
func BackingInstanceRestoreStagingIdentity(taskID, attemptID, pointID string) (step string, key []byte, err error) {
	if ids.Validate(ids.KindAttempt, attemptID) != nil {
		return "", nil, invalidBackupStaging()
	}
	step, _ = strings.CutPrefix(attemptID, string(ids.KindAttempt)+"_")
	key, err = BackupSourceStagingKey(taskID, step, pointID)
	if err != nil {
		return "", nil, err
	}
	return step, key, nil
}
