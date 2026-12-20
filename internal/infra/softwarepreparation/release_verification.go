package softwarepreparation

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func verifyReleaseChecksum(bundlePath, checksumPath, bundleName string) error {
	checksum, err := boundedFile(checksumPath, 1024)
	if err != nil {
		return err
	}
	fields := strings.Fields(string(checksum))
	if len(fields) != 2 || fields[1] != bundleName || len(fields[0]) != sha256.Size*2 {
		return errs.New(errs.KindStateConflict, "controller release checksum is invalid")
	}
	expected, err := hex.DecodeString(fields[0])
	if err != nil {
		return errs.New(errs.KindStateConflict, "controller release checksum is invalid")
	}
	bundle, err := os.Open(bundlePath)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer bundle.Close()
	hasher := sha256.New()
	read, err := io.Copy(hasher, io.LimitReader(bundle, maximumBundleBytes+1))
	if err != nil || read <= 0 || read > maximumBundleBytes || !bytes.Equal(expected, hasher.Sum(nil)) {
		return errs.New(errs.KindStateConflict, "controller release checksum differs from bundle")
	}
	return nil
}

func readAgentManifest(path, expectedTag string) (string, error) {
	value, err := boundedFile(path, 64<<10)
	if err != nil {
		return "", err
	}
	return decodeAgentManifest(value, expectedTag)
}

func decodeAgentManifest(value []byte, expectedTag string) (string, error) {
	var manifest struct {
		Tag   string `json:"tag"`
		Image string `json:"image"`
	}
	if err := decodeJSON(value, &manifest); err != nil || manifest.Tag != expectedTag ||
		!strings.HasPrefix(manifest.Image, "ghcr.io/aland20/groundplane-agent@sha256:") ||
		!digestPattern.MatchString(manifest.Image[strings.LastIndexByte(manifest.Image, '@')+1:]) {
		return "", errs.New(errs.KindStateConflict, "published Agent metadata is invalid")
	}
	return manifest.Image, nil
}
