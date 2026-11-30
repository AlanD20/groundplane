package releaseoperation

import (
	"errors"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/releasegroup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestSelectGroupDeployImagesPreservesSharedTag(t *testing.T) {
	// GRP-02: explicit shared tags override the saved default independently
	// for every member repository. An absent tag does not reuse a current tag.
	t.Parallel()

	group := imageSelectionGroup(t, "saved")
	for _, test := range []struct {
		name    string
		request string
		want    string
	}{
		{name: "explicit overrides saved", request: "reviewed", want: "reviewed"},
		{name: "omitted uses saved", want: "saved"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			images, err := selectGroupDeployImages(group, test.request, nil)
			if err != nil || len(images) != len(group.Order) {
				t.Fatalf("shared image selection = %v, %v", images, err)
			}
			for index, authored := range []string{"example/worker", "example/http"} {
				image := images[index]
				resolved, _, _, err := releaseImageWithTag(authored, image.tag, "serving")
				if err != nil || image.reference != "" || resolved != authored+":"+test.want {
					t.Fatalf("shared tag resolution %d = %q, %v", index, resolved, err)
				}
			}
		})
	}
	if _, err := selectGroupDeployImages(imageSelectionGroup(t, ""), "", nil); !errors.Is(
		err, errs.New(errs.KindReleaseGroupTagRequired, ""),
	) {
		t.Fatalf("missing shared tag = %v, want group tag required", err)
	}
}

func TestSelectGroupDeployImagesPreservesExactMemberReferences(t *testing.T) {
	// GRP-02: exact images must follow the declared order and stay pinned even
	// when the Group has a saved tag and members already have serving tags.
	t.Parallel()

	group := imageSelectionGroup(t, "saved")
	members := []releasegroup.MemberImage{
		{
			ServiceID: group.Order[0],
			Reference: "registry.groundplane.internal:5000/gitdelivery/worker@sha256:" + strings.Repeat("a", 64),
		},
		{
			ServiceID: group.Order[1],
			Reference: "registry.groundplane.internal:5000/gitdelivery/http@sha256:" + strings.Repeat("b", 64),
		},
	}
	images, err := selectGroupDeployImages(group, "", members)
	if err != nil || len(images) != len(members) {
		t.Fatalf("exact image selection = %v, %v", images, err)
	}
	for index, image := range images {
		resolved, tag, _, err := releaseImageWithTag(image.reference, image.tag, "")
		if err != nil || image.tag != "" || resolved != members[index].Reference || !strings.HasPrefix(tag, "sha-") {
			t.Fatalf("exact image resolution %d = %q (%q), %v", index, resolved, tag, err)
		}
	}
	for _, test := range []struct {
		name    string
		tag     string
		members []releasegroup.MemberImage
	}{
		{name: "ambiguous tag and exact images", tag: "explicit", members: members},
		{name: "reversed exact member order", members: []releasegroup.MemberImage{members[1], members[0]}},
		{name: "empty exact image selection", members: []releasegroup.MemberImage{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := selectGroupDeployImages(group, test.tag, test.members)
			if !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
				t.Fatalf("invalid exact selection error = %v, want validation failure", err)
			}
		})
	}
}

func imageSelectionGroup(t *testing.T, tag string) releasegroup.Group {
	t.Helper()
	first := ids.New(ids.KindService)
	second := ids.New(ids.KindService)
	group, err := releasegroup.New(releasegroup.Input{
		ID: ids.New(ids.KindReleaseGroup), EnvironmentID: ids.New(ids.KindEnvironment),
		Name: "application", ServiceIDs: []string{first, second}, Order: []string{second, first},
		DefaultTag: tag,
	})
	if err != nil {
		t.Fatal(err)
	}
	return group
}
