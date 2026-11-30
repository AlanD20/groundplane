package releasegroup

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestValidateMemberImages(t *testing.T) {
	// GRP-02: Each captured image belongs to exactly one ordered member.
	// A selection with swapped, missing, or substituted members must fail before
	// reaching the rollout planner, even when every image digest is valid.
	t.Parallel()

	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	first := ids.NewAt(ids.KindService, now, 3)
	second := ids.NewAt(ids.KindService, now, 4)
	foreign := ids.NewAt(ids.KindService, now, 5)
	group, err := New(Input{
		ID: ids.NewAt(ids.KindReleaseGroup, now, 1), EnvironmentID: ids.NewAt(ids.KindEnvironment, now, 2),
		Name: "application", ServiceIDs: []string{first, second}, Order: []string{second, first},
		DefaultTag: "manual", OnFailure: OnFailureSwitchBack,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	const registry = "registry.groundplane.internal:5000"
	firstImage := MemberImage{ServiceID: first, Reference: registry + "/http@sha256:" + strings.Repeat("a", 64)}
	secondImage := MemberImage{ServiceID: second, Reference: registry + "/worker@sha256:" + strings.Repeat("b", 64)}
	if err := ValidateMemberImages(group, []MemberImage{secondImage, firstImage}); err != nil {
		t.Fatalf("valid order with separate member images rejected: %v", err)
	}

	for name, images := range map[string][]MemberImage{
		"omitted member":    {secondImage},
		"extra member":      {secondImage, firstImage, {ServiceID: foreign, Reference: firstImage.Reference}},
		"swapped members":   {firstImage, secondImage},
		"duplicate service": {secondImage, secondImage},
		"foreign service":   {secondImage, {ServiceID: foreign, Reference: firstImage.Reference}},
		"tag only":          {secondImage, {ServiceID: first, Reference: registry + "/http:manual"}},
		"tag with digest":   {secondImage, {ServiceID: first, Reference: registry + "/http:manual@sha256:" + strings.Repeat("a", 64)}},
		"malformed digest":  {secondImage, {ServiceID: first, Reference: registry + "/http@sha256:" + strings.Repeat("a", 63)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := ValidateMemberImages(group, images); !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
				t.Fatalf("ValidateMemberImages() error = %v, want validation failure", err)
			}
		})
	}
}

func TestValidateMemberImagesPreservesGroupSizeBound(t *testing.T) {
	// GRP-02: An exact-image request cannot widen the bounded native Group
	// rollout or recover an invalid captured membership by submitting a slice.
	t.Parallel()

	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	const reference = "registry.groundplane.internal:5000/shared@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	services := make([]string, MaximumMembers+1)
	images := make([]MemberImage, len(services))
	for index := range services {
		services[index] = ids.NewAt(ids.KindService, now, int64(index+3))
		images[index] = MemberImage{ServiceID: services[index], Reference: reference}
	}
	group, err := New(Input{
		ID: ids.NewAt(ids.KindReleaseGroup, now, 1), EnvironmentID: ids.NewAt(ids.KindEnvironment, now, 2),
		Name: "application", ServiceIDs: services[:MaximumMembers],
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if err := ValidateMemberImages(group, images[:MaximumMembers]); err != nil {
		t.Fatalf("maximum group rejected: %v", err)
	}
	if err := ValidateMemberImages(group, images); !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
		t.Fatalf("oversized image selection error = %v, want validation failure", err)
	}
	group.ServiceIDs, group.Order = services, services
	if err := ValidateMemberImages(group, images); !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
		t.Fatalf("oversized captured group error = %v, want validation failure", err)
	}
}
