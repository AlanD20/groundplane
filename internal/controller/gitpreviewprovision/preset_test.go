package gitpreviewprovision

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
)

func TestReviewedPresetRejectsMutableImageAndAmbiguousReadinessPath(t *testing.T) {
	base := gitpreviewpreset.Preset{
		Image: "registry.example.test/preview@sha256:" + strings.Repeat("a", 64), Port: 8080,
		HealthPath: "/ready", CPUMillicore: 500, MemoryMiB: 128,
	}
	originalID, err := base.ID()
	if err != nil {
		t.Fatal(err)
	}
	otherPort := base
	otherPort.Port++
	changedID, err := otherPort.ID()
	if err != nil || changedID == originalID {
		t.Fatalf("an altered healthy preset did not change its approved digest: %v", err)
	}
	mutableImage := base
	mutableImage.Image = "registry.example.test/preview:latest"
	if _, err := mutableImage.ID(); err == nil {
		t.Fatal("mutable image accepted")
	}
	externalProbe := base
	externalProbe.HealthPath = "//another-host/ready"
	if _, err := externalProbe.ID(); err == nil {
		t.Fatal("ambiguous probe destination accepted")
	}
}

func TestPreviewAllocationMustBeCanonicalChildInsideReviewedPool(t *testing.T) {
	for _, test := range []struct {
		name, child string
		want        bool
	}{
		{name: "child", child: "10.248.0.16/28", want: true},
		{name: "next pool", child: "10.248.1.0/28"},
		{name: "host address", child: "10.248.0.17/28"},
		{name: "oversized", child: "10.248.0.0/27"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := allocatedPool("10.248.0.0/24", test.child); got != test.want {
				t.Fatalf("allocatedPool() = %t, want %t", got, test.want)
			}
		})
	}
}
