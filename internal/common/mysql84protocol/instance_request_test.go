package mysql84protocol

import (
	"encoding/hex"
	"testing"
	"time"
)

// BAK-24: retaining a started container must still resolve the digest it was
// labeled with before authority hashing was shared with the Controller.
func TestMySQLLoaderRequestDigestsPreserveRecordedLabels(t *testing.T) {
	const oldBootLabel = "7f3d67127968424cd0c07f85069e2c4264bef2cb17236f64747cd7e3a7786bd6"
	const oldLoaderLabel = "b443c3fe1bba44b197df3a245ac08748e7096b3e874bfbfee962c7fe429acc28"
	candidate := InstanceCandidateRequest{TaskID: "task", AttemptID: "attempt", PointID: "point", ServiceID: "service",
		ImageReference: "image-ref", ImageID: "image-id", ExpectedCatalogInventorySHA256: "catalog"}
	boot, err := candidate.Digest()
	if err != nil || hex.EncodeToString(boot[:]) != oldBootLabel {
		t.Fatalf("changed existing candidate boot identity: %x %v", boot, err)
	}
	startedAt := time.Date(2026, 12, 6, 10, 59, 59, 0, time.FixedZone("west", -60*60))
	loader := InstanceToolRequest{
		Operation: InstanceToolRestore,
		TaskID:    "task",
		AttemptID: "attempt",
		PointID:   "point",
		Runtime: InstanceRuntime{ContainerID: "container", ImageID: "image-id", StartedAt: startedAt,
			ServiceID: "service", ServerUUID: "server-uuid", DataVolume: "data", IsolationNetwork: "network"},
		ToolImageReference:             "tool-ref",
		ToolImageID:                    "tool-id",
		StagingVolume:                  "archive",
		ExpectedCatalogInventorySHA256: "catalog",
		ExcludedUsers:                  []string{},
	}
	restored, err := loader.Digest()
	if err != nil || hex.EncodeToString(restored[:]) != oldLoaderLabel {
		t.Fatalf("changed existing loader identity: %x %v", restored, err)
	}
}
