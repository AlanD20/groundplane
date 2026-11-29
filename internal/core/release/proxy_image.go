package release

import (
	"encoding/hex"
	"strings"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ProxyImage is the frozen image authority of one stable Service proxy.
// It is separate from the operator workload and survives historical rerenders.
type ProxyImage struct {
	Repository  string                   `json:"repository"`
	IndexDigest string                   `json:"index_digest"`
	SelectedTag string                   `json:"selected_tag,omitempty"`
	Platform    componentsdk.OCIPlatform `json:"platform"`
}

func (image ProxyImage) Reference() string {
	return image.Repository + "@sha256:" + image.Platform.ChildDigest
}

// MatchesLocalImageID accepts either ID Docker can report for the pinned platform image.
func (image ProxyImage) MatchesLocalImageID(id string) bool {
	return id == "sha256:"+image.Platform.ConfigDigest || id == "sha256:"+image.Platform.ChildDigest
}

func (image ProxyImage) Validate() error {
	p := image.Platform
	if image.Repository == "" || strings.ContainsAny(image.Repository, "@ \t\r\n") ||
		!componentsdk.ValidOCIImageTag(image.SelectedTag) ||
		p.OS != "linux" ||
		p.Architecture != "amd64" && p.Architecture != "arm64" ||
		p.Architecture == "amd64" && p.Variant != "" ||
		p.Architecture == "arm64" && p.Variant != "" && p.Variant != "v8" {
		return errs.New(errs.KindValidationFailed, "release proxy image authority is invalid")
	}
	for _, digest := range []string{image.IndexDigest, p.ChildDigest, p.ConfigDigest} {
		decoded, err := hex.DecodeString(digest)
		if err != nil || len(decoded) != 32 || strings.ToLower(digest) != digest {
			return errs.New(errs.KindValidationFailed, "release proxy image digest is invalid")
		}
	}
	return nil
}
