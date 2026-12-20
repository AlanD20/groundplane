// Package mysql84protocol describes authenticated native MySQL Shell artifacts.
package mysql84protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// The release packager embeds this catalog in the authenticated Controller
// binary. It cannot be supplied by an operator or a running database.
var releaseIndexBase64 string

const MaximumReleaseIndexBytes = 4096

type ReleaseIndex struct {
	Schema uint32         `json:"schema"`
	Image  string         `json:"image"`
	Images []ReleaseImage `json:"images"`
}

type ReleaseImage struct {
	Architecture     string `json:"architecture"`
	Variant          string `json:"variant"`
	RepositoryDigest string `json:"repository_digest"`
	ConfigDigest     string `json:"config_digest"`
}

func CompiledRelease() (ReleaseIndex, error) {
	if releaseIndexBase64 == "" {
		return ReleaseIndex{}, errs.New(errs.KindStrategyNotImplemented,
			"this Controller build does not contain a managed MySQL Shell release")
	}
	if len(releaseIndexBase64) > base64.StdEncoding.EncodedLen(MaximumReleaseIndexBytes) {
		return ReleaseIndex{}, invalidMySQLShellRelease()
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(releaseIndexBase64)
	if err != nil {
		return ReleaseIndex{}, invalidMySQLShellRelease()
	}
	return DecodeReleaseIndex(raw)
}

func DecodeReleaseIndex(raw []byte) (ReleaseIndex, error) {
	var index ReleaseIndex
	if len(raw) == 0 || len(raw) > MaximumReleaseIndexBytes {
		return index, invalidMySQLShellRelease()
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&index); err != nil {
		return ReleaseIndex{}, invalidMySQLShellRelease()
	}
	canonical, err := json.Marshal(index)
	if err != nil || !bytes.Equal(canonical, bytes.TrimSpace(raw)) || index.Validate() != nil {
		return ReleaseIndex{}, invalidMySQLShellRelease()
	}
	return index, nil
}

func (index ReleaseIndex) Validate() error {
	if index.Schema != 1 || len(index.Images) != 2 || !imageref.IsDigestPinned(index.Image) {
		return invalidMySQLShellRelease()
	}
	first := index.Images[0]
	repository, indexDigest, _ := strings.Cut(index.Image, "@")
	previous := ""
	for _, image := range index.Images {
		childRepository, manifest, _ := strings.Cut(image.RepositoryDigest, "@")
		if image.Validate() != nil || image.Architecture <= previous || childRepository != repository ||
			manifest == indexDigest || image.ConfigDigest == indexDigest {
			return invalidMySQLShellRelease()
		}
		previous = image.Architecture
	}
	if first.RepositoryDigest == index.Images[1].RepositoryDigest ||
		first.ConfigDigest == index.Images[1].ConfigDigest {
		return invalidMySQLShellRelease()
	}
	return nil
}

func (image ReleaseImage) Validate() error {
	_, manifest, _ := strings.Cut(image.RepositoryDigest, "@")
	if (image.Architecture != "amd64" && image.Architecture != "arm64") ||
		image.Architecture == "amd64" && image.Variant != "" ||
		image.Architecture == "arm64" && image.Variant != "" && image.Variant != "v8" ||
		!imageref.IsDigestPinned(image.RepositoryDigest) || !workloadimage.LocalIDValid(image.ConfigDigest) ||
		image.ConfigDigest == manifest {
		return invalidMySQLShellRelease()
	}
	return nil
}

func (index ReleaseIndex) Select(architecture string) (ReleaseImage, error) {
	if err := index.Validate(); err != nil {
		return ReleaseImage{}, err
	}
	for _, image := range index.Images {
		if image.Architecture == architecture {
			return image, nil
		}
	}
	return ReleaseImage{}, errs.New(
		errs.KindStrategyNotImplemented,
		"MySQL Shell release does not support the selected Agent platform",
	)
}

// MatchesLocalID accepts the two Docker storage backends' identities for a
// native manifest. A multi-platform index digest is not a native identity.
func (image ReleaseImage) MatchesLocalID(localID string) bool {
	_, manifest, pinned := strings.Cut(image.RepositoryDigest, "@")
	return pinned && workloadimage.LocalIDValid(localID) && (localID == manifest || localID == image.ConfigDigest)
}

func invalidMySQLShellRelease() error {
	return errs.New(errs.KindValidationFailed, "managed MySQL Shell release catalog is invalid")
}
