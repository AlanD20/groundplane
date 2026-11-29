package agentbootstrap

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"io"
	"os"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

const maximumCABytes = 16 << 10

func readControllerCA(ctx context.Context, path string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return "", errs.Wrap(errs.KindValidationFailed, err)
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return "", errs.Wrap(errs.KindValidationFailed, err)
	}
	if !stat.Mode().IsRegular() || stat.Mode().Perm()&0022 != 0 || stat.Size() == 0 || stat.Size() > maximumCABytes {
		return "", invalidControllerCA()
	}
	raw, err := io.ReadAll(io.LimitReader(file, maximumCABytes+1))
	if err != nil {
		return "", errs.Wrap(errs.KindValidationFailed, err)
	}
	defer clear(raw)
	bundle := certificateBundle(raw, true)
	if len(raw) > maximumCABytes || bundle == "" {
		return "", invalidControllerCA()
	}
	return bundle, nil
}

func invalidControllerCA() error {
	return errs.New(
		errs.KindValidationFailed,
		"remote Agent bootstrap requires a protected public Controller CA bundle",
	)
}

// Accept only public X.509 PEM. Distributing the configured trust bundle must
// never disclose a key from a combined certificate and private-key file.
func certificateBundle(raw []byte, authority bool) string {
	remaining := bytes.TrimSpace(raw)
	var bundle bytes.Buffer
	for len(remaining) > 0 {
		if !bytes.HasPrefix(remaining, []byte("-----BEGIN CERTIFICATE-----")) {
			return ""
		}
		block, rest := pem.Decode(remaining)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return ""
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil || certificate.IsCA != authority ||
			(authority && certificate.KeyUsage&x509.KeyUsageCertSign == 0) {
			return ""
		}
		bundle.Write(pem.EncodeToMemory(block))
		remaining = bytes.TrimSpace(rest)
	}
	return bundle.String()
}
