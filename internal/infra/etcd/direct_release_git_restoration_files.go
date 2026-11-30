package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
)

// A successful Release either left the original file head untouched or moved
// it to this exact candidate in the same settlement transaction. The prior
// snapshot and selected writes come from the sealed Work, not current intent.
func (ledger *ReleaseLedger) loadGitReleaseRestorationFiles(ctx context.Context,
	capture runtimeconfiguration.WorkCapture, releaseRevision, revision int64,
) (*runtimeconfiguration.Reference, []taskmaterialization.Record, keyvalue.Condition, error) {
	var noGuard keyvalue.Condition
	key := runtimeconfiguration.HeadKey(capture.Current.EnvironmentID)
	head, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return nil, nil, noGuard, err
	}
	if head == nil || head.ReadRevision != revision || len(head.Values) != 1 {
		return nil, nil, noGuard, invalidGitReleaseRestoration("Git Release configuration head could not be verified")
	}
	defer keyvalue.ClearValues(head.Values)
	expected, expectedRevision := capture.Prior, capture.PriorRevision
	if len(capture.Destinations) != 0 && (capture.Prior == nil || *capture.Prior != capture.Current) {
		expected, expectedRevision = &capture.Current, releaseRevision
	}
	if !matchesGitReleaseFileHead(head.Values[0], key, expected, expectedRevision) {
		return nil, nil, noGuard, invalidGitReleaseRestoration(
			"acknowledged configuration changed after the successful Git Release",
		)
	}
	prior, files, err := ledger.LoadCapturedRestorationConfiguration(ctx, capture, revision)
	if err != nil {
		return nil, nil, noGuard, err
	}
	return prior, files, keyvalue.Condition{Key: key, ModRevision: expectedRevision}, nil
}

func matchesGitReleaseFileHead(
	value *keyvalue.KeyValue,
	key string,
	expected *runtimeconfiguration.Reference,
	revision int64,
) bool {
	if expected == nil {
		return value == nil && revision == 0
	}
	if value == nil || value.Key != key || value.ModRevision != revision || revision <= 0 {
		return false
	}
	actual, err := runtimeconfiguration.DecodeReference(value.Value)
	return err == nil && actual == *expected
}
