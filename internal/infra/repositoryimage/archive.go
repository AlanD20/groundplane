// Package repositoryimage publishes verified OCI output from a managed build.
package repositoryimage

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	maximumArchiveSize = 16 << 30
	maximumDocument    = 4 << 20
	maximumLayers      = 256
	maximumEntries     = maximumLayers + 8
	tarpad             = 512
)

type archivePart struct {
	offset int64
	size   int64
}

type archiveBlob struct {
	archivePart
	digest digest.Digest
}

type verifiedArchive struct {
	manifestDigest digest.Digest
	manifest       []byte
	blobs          []archiveBlob
}

func verifyArchive(ctx context.Context, input PublishInput) (verifiedArchive, error) {
	if input.Archive == nil || input.Size < 2*tarpad || input.Size > maximumArchiveSize ||
		input.Size%tarpad != 0 || !supportedPlatform(input.Platform) {
		return verifiedArchive{}, invalidArchive()
	}
	files, err := indexArchive(ctx, input.Archive, input.Size)
	if err != nil {
		return verifiedArchive{}, err
	}
	layout, err := readDocument[ocispec.ImageLayout](input.Archive, files[ocispec.ImageLayoutFile])
	if err != nil || layout.Version != ocispec.ImageLayoutVersion {
		return verifiedArchive{}, invalidArchive()
	}
	index, err := readDocument[ocispec.Index](input.Archive, files[ocispec.ImageIndexFile])
	if err != nil || index.SchemaVersion != 2 || !allowedDocumentType(index.MediaType, ocispec.MediaTypeImageIndex) ||
		len(index.Manifests) != 1 || index.ArtifactType != "" || index.Subject != nil {
		return verifiedArchive{}, invalidArchive()
	}
	manifestDescriptor := index.Manifests[0]
	if manifestDescriptor.MediaType != ocispec.MediaTypeImageManifest ||
		(manifestDescriptor.Platform != nil && !matchesPlatform(*manifestDescriptor.Platform, input.Platform)) {
		return verifiedArchive{}, invalidArchive()
	}
	manifest, err := readVerifiedDocument(ctx, input.Archive, files, manifestDescriptor)
	if err != nil {
		return verifiedArchive{}, err
	}
	var leaf ocispec.Manifest
	if err := decodeOCI(manifest, &leaf); err != nil || leaf.SchemaVersion != 2 ||
		!allowedDocumentType(leaf.MediaType, ocispec.MediaTypeImageManifest) || leaf.ArtifactType != "" ||
		leaf.Subject != nil || len(leaf.Layers) > maximumLayers || leaf.Config.MediaType != ocispec.MediaTypeImageConfig ||
		leaf.Config.Digest == manifestDescriptor.Digest {
		return verifiedArchive{}, invalidArchive()
	}
	configBytes, err := readVerifiedDocument(ctx, input.Archive, files, leaf.Config)
	if err != nil {
		return verifiedArchive{}, err
	}
	var config ocispec.Image
	if err := decodeOCI(configBytes, &config); err != nil || !matchesPlatform(config.Platform, input.Platform) ||
		config.RootFS.Type != "layers" || len(config.RootFS.DiffIDs) != len(leaf.Layers) {
		return verifiedArchive{}, invalidArchive()
	}
	return verifyLayers(ctx, input.Archive, files, manifestDescriptor, manifest, leaf, config.RootFS.DiffIDs)
}

func verifyLayers(ctx context.Context, archive io.ReaderAt, files map[string]archivePart, manifest ocispec.Descriptor,
	manifestBytes []byte, leaf ocispec.Manifest, diffIDs []digest.Digest,
) (verifiedArchive, error) {
	config := leaf.Config.Digest
	blobs := []archiveBlob{{archivePart: files[blobName(config)], digest: config}}
	seen := make(map[digest.Digest]ocispec.Descriptor, len(leaf.Layers))
	for i, layer := range leaf.Layers {
		if layer.Digest == config || layer.Digest == manifest.Digest || !validLayerMediaType(layer.MediaType) ||
			!validDigest(diffIDs[i]) {
			return verifiedArchive{}, invalidArchive()
		}
		part, err := matchDescriptor(files, layer)
		if err != nil {
			return verifiedArchive{}, err
		}
		if prior, exists := seen[layer.Digest]; exists {
			if prior.Size != layer.Size || prior.MediaType != layer.MediaType {
				return verifiedArchive{}, invalidArchive()
			}
			continue
		}
		if err := verifyDigest(ctx, io.NewSectionReader(archive, part.offset, part.size), layer.Digest, part.size); err != nil {
			return verifiedArchive{}, err
		}
		seen[layer.Digest] = layer
		blobs = append(blobs, archiveBlob{archivePart: part, digest: layer.Digest})
	}
	// Account for both layout documents, the manifest, the config and each
	// unique layer. The exporter is configured to emit one image only.
	if len(files) != len(blobs)+3 {
		return verifiedArchive{}, invalidArchive()
	}
	return verifiedArchive{manifestDigest: manifest.Digest, manifest: manifestBytes, blobs: blobs}, nil
}

func indexArchive(ctx context.Context, source io.ReaderAt, size int64) (map[string]archivePart, error) {
	input := io.NewSectionReader(source, 0, size)
	stream := tar.NewReader(input)
	files := make(map[string]archivePart)
	seen := make(map[string]struct{})
	var lastDataEnd int64
	for entries := 0; ; entries++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		header, err := stream.Next()
		if err == io.EOF {
			break
		}
		if err != nil || entries == maximumEntries || len(header.PAXRecords) != 0 ||
			strings.HasPrefix(header.Name, "/") {
			return nil, invalidArchive()
		}
		name := strings.TrimPrefix(header.Name, "./")
		offset, err := input.Seek(0, io.SeekCurrent)
		if err != nil || header.Size < 0 || header.Size > size-offset {
			return nil, invalidArchive()
		}
		lastDataEnd = offset + ((header.Size + tarpad - 1) / tarpad * tarpad)
		if header.Typeflag == tar.TypeDir {
			name = strings.TrimSuffix(name, "/")
			if header.Size != 0 || (name != "" && name != "." && name != "blobs" && name != "blobs/sha256") {
				return nil, invalidArchive()
			}
		} else if header.Typeflag == tar.TypeReg && allowedArchiveFile(name) && header.Size > 0 {
			files[name] = archivePart{offset: offset, size: header.Size}
		} else {
			return nil, invalidArchive()
		}
		if _, duplicate := seen[name]; duplicate {
			return nil, invalidArchive()
		}
		seen[name] = struct{}{}
	}
	// Require both end blocks and reject data after the tar terminator. Permit
	// conventional record padding without allowing a large ignored suffix.
	padding := size - lastDataEnd
	if padding < 2*tarpad || padding > 1<<20 {
		return nil, invalidArchive()
	}
	trailing := make([]byte, padding)
	if _, err := source.ReadAt(trailing, lastDataEnd); err != nil || len(bytes.Trim(trailing, "\x00")) != 0 {
		return nil, invalidArchive()
	}
	return files, nil
}

func allowedArchiveFile(name string) bool {
	if name == ocispec.ImageLayoutFile || name == ocispec.ImageIndexFile {
		return true
	}
	encoded, found := strings.CutPrefix(name, "blobs/sha256/")
	return found && validDigest(digest.Digest("sha256:"+encoded))
}

func blobName(value digest.Digest) string { return "blobs/sha256/" + value.Encoded() }

func matchDescriptor(files map[string]archivePart, descriptor ocispec.Descriptor) (archivePart, error) {
	if !validDigest(descriptor.Digest) || len(descriptor.URLs) != 0 || len(descriptor.Data) != 0 {
		return archivePart{}, invalidArchive()
	}
	part, found := files[blobName(descriptor.Digest)]
	if !found || part.size != descriptor.Size {
		return archivePart{}, invalidArchive()
	}
	return part, nil
}

func readVerifiedDocument(ctx context.Context, archive io.ReaderAt, files map[string]archivePart,
	descriptor ocispec.Descriptor,
) ([]byte, error) {
	part, err := matchDescriptor(files, descriptor)
	if err != nil {
		return nil, err
	}
	value, err := readMetadata(archive, part)
	if err != nil {
		return nil, err
	}
	if err := verifyDigest(ctx, bytes.NewReader(value), descriptor.Digest, part.size); err != nil {
		return nil, err
	}
	return value, nil
}

func readDocument[T any](archive io.ReaderAt, part archivePart) (T, error) {
	var value T
	data, err := readMetadata(archive, part)
	if err != nil {
		return value, err
	}
	if err := decodeOCI(data, &value); err != nil {
		return value, invalidArchive()
	}
	return value, nil
}

func decodeOCI[T any](data []byte, value *T) error {
	// OCI documents need not be canonical, but duplicate member names must
	// not allow the validator and the registry to see different descriptors.
	if _, err := jcs.Canonicalize(data); err != nil {
		return invalidArchive()
	}
	return json.Unmarshal(data, value)
}

func readMetadata(archive io.ReaderAt, part archivePart) ([]byte, error) {
	if part.size <= 0 || part.size > maximumDocument {
		return nil, invalidArchive()
	}
	data := make([]byte, part.size)
	if _, err := archive.ReadAt(data, part.offset); err != nil {
		return nil, invalidArchive()
	}
	return data, nil
}

func verifyDigest(ctx context.Context, source io.Reader, expected digest.Digest, size int64) error {
	hash := sha256.New()
	count, err := io.Copy(hash, contextReader{ctx: ctx, Reader: source})
	if cancel := ctx.Err(); cancel != nil {
		return cancel
	}
	if err != nil || count != size || hex.EncodeToString(hash.Sum(nil)) != expected.Encoded() {
		return invalidArchive()
	}
	return nil
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (reader contextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.Reader.Read(buffer)
}

func allowedDocumentType(actual, expected string) bool { return actual == "" || actual == expected }

func validDigest(value digest.Digest) bool {
	return value.Validate() == nil && value.Algorithm() == digest.SHA256 &&
		value.Encoded() != strings.Repeat("0", sha256.Size*2)
}

func validLayerMediaType(mediaType string) bool {
	switch mediaType {
	case ocispec.MediaTypeImageLayer, ocispec.MediaTypeImageLayerGzip, ocispec.MediaTypeImageLayerZstd:
		return true
	default:
		return false
	}
}

func supportedPlatform(value string) bool { return value == "linux/amd64" || value == "linux/arm64" }

func matchesPlatform(platform ocispec.Platform, expected string) bool {
	return platform.OS+"/"+platform.Architecture == expected && platform.OSVersion == "" &&
		len(platform.OSFeatures) == 0 &&
		(platform.Variant == "" || expected == "linux/arm64" && platform.Variant == "v8")
}

func invalidArchive() error {
	return errs.New(errs.KindValidationFailed, "managed build output is not a valid single-platform OCI archive")
}
