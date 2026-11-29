package agentworkjournal

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// BeginRemoteImage durably marks the local effect boundary. A repeated Start
// can only inspect. Any exact outbound report already saved by nativeExchange
// is returned for replay without another host call.
func (journal *Journal) BeginRemoteImage(
	ctx context.Context,
	attempt workexecution.Attempt,
) (bool, *string, error) {
	fresh, message, err := journal.beginStandalone(
		ctx,
		attempt,
		func(record *attemptRecord) **standaloneRecord {
			return &record.RemoteImage
		},
	)
	if message == nil || err != nil {
		return fresh, nil, err
	}
	_, report, err := remotefetch.DecodeReport(
		message.GetRemoteImageResultRequest(),
		attempt.Executor,
	)
	return false, &report, err
}
