package softwarepreparation

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// ResolveAgentRelease verifies the selected release's metadata and returns the
// published immutable image reference for destination hosts of any supported architecture.
func (preparer *Preparer) ResolveAgentRelease(ctx context.Context, tag string) (string, error) {
	if !validOriginalRef(tag) || !validReleaseTag(SelectionAgent, tag) {
		return "", errs.New(errs.KindValidationFailed, "Select a published Agent release in the agent/v namespace")
	}
	release, err := preparer.resolveComponentRelease(ctx, SelectionAgent, tag, HostPlatform())
	if err != nil {
		return "", err
	}
	asset := release.Assets[0] // Agent releases have exactly one required asset, agent.json.
	response, err := preparer.openDownload(ctx, releaseAssetURL(tag, asset.Name), asset.Size, asset.Size)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	var payload bytes.Buffer
	if err := verifyDownload(response.Body, &payload, asset.Size, asset.Size, asset.SHA256); err != nil {
		return "", err
	}
	return decodeAgentManifest(payload.Bytes(), tag)
}
