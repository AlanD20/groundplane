package composerender

import (
	"sort"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

// BackingRuntimeImage captures the selected host manifest for a single native
// Backing Service runtime. It is separate from Release and Component ownership.
type BackingRuntimeImage struct {
	ServiceID    string
	Repository   string
	SelectedTag  string
	IndexDigest  string
	ChildDigest  string
	ConfigDigest string
	Architecture string
	Variant      string
}

func (image BackingRuntimeImage) Reference() string {
	return image.Repository + "@sha256:" + image.ChildDigest
}

func (image BackingRuntimeImage) SelectedReference() string {
	return image.Repository + ":" + image.SelectedTag + "@sha256:" + image.ChildDigest
}

func validateBackingRuntimeImage(input ComposeRenderInput) error {
	image := input.BackingRuntimeImage
	if image == nil {
		return nil
	}
	if input.ProjectOwnerKind != ComposeProjectOwnerBacking || len(input.Releases) != 0 ||
		len(input.Identities.Services) != 1 || input.Identities.Services[0].ID != image.ServiceID ||
		input.Identities.Services[0].ComponentID != "" || image.SelectedTag == "" ||
		!componentsdk.ValidOCIImageTag(image.SelectedTag) || !imageref.IsDigestPinned(image.Reference()) ||
		!validPlatformSHA256(image.IndexDigest) || !validPlatformSHA256(image.ChildDigest) ||
		!validPlatformSHA256(image.ConfigDigest) || image.Architecture != "amd64" && image.Architecture != "arm64" ||
		image.Architecture == "amd64" && image.Variant != "" ||
		image.Architecture == "arm64" && image.Variant != "" && image.Variant != "v8" {
		return errs.New(errs.KindValidationFailed, "selected Backing runtime image authority is invalid")
	}
	return nil
}

func bindBackingRuntimeImage(
	image *BackingRuntimeImage,
	authored composetypes.ServiceConfig,
	service *agentpb.ComposeService,
) error {
	if image == nil {
		return nil
	}
	if service.GetServiceId() != image.ServiceID || authored.Image != image.Reference() ||
		authored.PullPolicy != "never" ||
		service.GetExpectedReplicas() != 1 {
		return errs.New(errs.KindValidationFailed, "Backing runtime must use the exact sealed local image")
	}
	service.ImageRepository, service.ImageSelectedTag = image.Repository, image.SelectedTag
	service.ImageIndexDigest = mustDecodePlatformDigest(image.IndexDigest)
	service.ImageChildDigest = mustDecodePlatformDigest(image.ChildDigest)
	service.ImageConfigDigest = mustDecodePlatformDigest(image.ConfigDigest)
	service.ImageOs, service.ImageArchitecture, service.ImageVariant = "linux", image.Architecture, image.Variant
	for key, value := range map[string]string{
		"com.groundplane.image-index-digest":  "sha256:" + image.IndexDigest,
		"com.groundplane.image-child-digest":  "sha256:" + image.ChildDigest,
		"com.groundplane.image-config-digest": "sha256:" + image.ConfigDigest,
		"com.groundplane.image-platform":      "linux/" + image.Architecture + platformVariantSuffix(image.Variant),
	} {
		authored.Labels[key] = value
		service.ExpectedLabels = append(service.ExpectedLabels, &agentpb.LabelPair{Key: key, Value: value})
	}
	sort.Slice(service.ExpectedLabels, func(left, right int) bool {
		return service.ExpectedLabels[left].Key < service.ExpectedLabels[right].Key
	})
	return nil
}
