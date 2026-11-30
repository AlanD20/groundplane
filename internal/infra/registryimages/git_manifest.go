package registryimages

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/infra/registryconfiguration"
	"github.com/AlanD20/groundplane/pkg/errs"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	maximumGitLayers    = 256
	maximumGitBlobBytes = 16 << 30
)

// GitBlob is a content-addressed config or layer granted by a Git image manifest.
type GitBlob struct {
	Digest string
	Size   int64
}

type GitManifest struct {
	Size  int64
	Blobs []GitBlob
}

// ResolveManagedGitImage verifies a digest-selected build in the installer's
// registry without requiring the Controller's host Docker engine.
func (Local) ResolveManagedGitImage(
	ctx context.Context, requested, architecture string,
) (imagefetch.Plan, GitManifest, error) {
	if _, _, err := remotefetch.ParseGitReference(requested); err != nil {
		return imagefetch.Plan{}, GitManifest{}, err
	}
	settings, err := registryconfiguration.Read(ctx)
	if err != nil {
		return imagefetch.Plan{}, GitManifest{}, err
	}
	registryClient, err := newClient(nil, settings.Certificate, settings.Username, settings.Password, architecture)
	if err != nil {
		return imagefetch.Plan{}, GitManifest{}, err
	}
	// This metadata-only client does not own an engine, so there is no fallible
	// cleanup beyond closing its idle registry connections.
	defer registryClient.http.CloseIdleConnections()
	return registryClient.resolveGitManifest(ctx, requested)
}

func (registryClient *Client) resolveGitManifest(
	ctx context.Context, requested string,
) (imagefetch.Plan, GitManifest, error) {
	plan, manifest, err := registryClient.resolve(ctx, requested, true)
	if err != nil {
		if contextErr := ctx.Err(); contextErr != nil {
			return imagefetch.Plan{}, GitManifest{}, contextErr
		}
		return imagefetch.Plan{}, GitManifest{}, errs.New(
			errs.KindStateConflict, "managed Git image is unavailable or does not match its selected platform manifest",
		)
	}
	if err := remotefetch.ValidateGitPlan(plan); err != nil {
		return imagefetch.Plan{}, GitManifest{}, err
	}
	blobs, err := gitManifestBlobs(manifest.Manifest)
	if err != nil {
		return imagefetch.Plan{}, GitManifest{}, err
	}
	return plan, GitManifest{Size: manifest.Size, Blobs: blobs}, nil
}

func gitManifestBlobs(manifest ocispec.Manifest) ([]GitBlob, error) {
	config := manifest.Config
	if manifest.ArtifactType != "" || manifest.Subject != nil || len(manifest.Layers) > maximumGitLayers ||
		len(config.URLs) != 0 || (config.MediaType != ocispec.MediaTypeImageConfig &&
		config.MediaType != "application/vnd.docker.container.image.v1+json") {
		return nil, invalidGitManifestBlobs()
	}
	blobs := make([]GitBlob, 1, 1+len(manifest.Layers))
	blobs[0] = GitBlob{Digest: config.Digest.String(), Size: config.Size}
	total := config.Size
	verified := make(map[string]ocispec.Descriptor, len(manifest.Layers))
	for _, layer := range manifest.Layers {
		digest := layer.Digest.String()
		if layer.Digest.Validate() != nil || layer.Digest.Algorithm().String() != "sha256" ||
			layer.Size <= 0 || len(layer.URLs) != 0 || !gitLayerMediaType(layer.MediaType) || digest == blobs[0].Digest {
			return nil, invalidGitManifestBlobs()
		}
		if prior, duplicate := verified[digest]; duplicate {
			if prior.Size != layer.Size || prior.MediaType != layer.MediaType {
				return nil, invalidGitManifestBlobs()
			}
			continue
		}
		if layer.Size > maximumGitBlobBytes-total {
			return nil, invalidGitManifestBlobs()
		}
		total += layer.Size
		verified[digest] = layer
		blobs = append(blobs, GitBlob{Digest: digest, Size: layer.Size})
	}
	return blobs, nil
}

func gitLayerMediaType(value string) bool {
	switch value {
	case ocispec.MediaTypeImageLayer, ocispec.MediaTypeImageLayerGzip, ocispec.MediaTypeImageLayerZstd,
		"application/vnd.docker.image.rootfs.diff.tar.gzip":
		return true
	default:
		return false
	}
}

func invalidGitManifestBlobs() error {
	return errs.New(errs.KindStateConflict, "managed Git image contains invalid or oversized blob descriptors")
}
