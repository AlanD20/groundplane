package idempotency

import (
	"net/http"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
)

// GitServiceFetchRun identifies the native local Service Fetch replay locator
// used by one managed Git build. Platform and ordinary Runner Fetch keys are
// outside this authority.
func GitServiceFetchRun(locator IdempotencyLocator) (string, bool) {
	if locator.ScopeKind != IdempotencyScopeEnvironment || locator.Method != http.MethodPost ||
		locator.Route != "/services/{id}/images/fetch" || ids.Validate(ids.KindEnvironment, locator.ScopeID) != nil {
		return "", false
	}
	requestID, prefixed := strings.CutPrefix(locator.Key, "git.fetch.")
	return requestID, prefixed && ids.Validate(ids.KindOperation, requestID) == nil
}

func retiredGitFetchScope(marker IdempotencyMarker) (gitgroupauthority.Scope, bool) {
	if marker.Kind == IdempotencyMarkerTask && marker.State == IdempotencyMarkerCompleted {
		if _, exact := GitServiceFetchRun(marker.Locator); exact {
			return gitgroupauthority.Environment(marker.Locator.ScopeID), true
		}
	}
	return gitgroupauthority.Scope{}, false
}
