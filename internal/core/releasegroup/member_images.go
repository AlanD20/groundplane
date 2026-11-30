package releasegroup

import "github.com/AlanD20/groundplane/internal/common/imageref"

// MemberImage selects a digest-pinned image for one member of an exact-image
// deployment. The caller supplies the captured Group and its image authority.
type MemberImage struct {
	ServiceID string
	Reference string
}

// ValidateMemberImages requires a complete image selection in the captured
// rollout order. It does not resolve images, tags, or Fetch receipts.
func ValidateMemberImages(group Group, images []MemberImage) error {
	if err := Validate(group); err != nil {
		return err
	}
	if len(images) != len(group.Order) {
		return validation("release group requires one image for every member")
	}
	for index, image := range images {
		if image.ServiceID != group.Order[index] {
			return validation("release group image selection must match the declared member order")
		}
		if len(image.Reference) > 512 || !imageref.IsDigestPinned(image.Reference) {
			return validation(
				"release group member image must be a SHA-256 digest-pinned registry reference of at most 512 bytes",
			)
		}
	}
	return nil
}
