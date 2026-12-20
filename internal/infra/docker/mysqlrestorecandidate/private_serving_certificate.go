package mysqlrestorecandidate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

const mysqlServingCertificateLimit = 16 << 10

// ReadPrivateServingCertificatePin observes the default public certificate in
// the exact isolated candidate before its data is transferred. Docker owns the
// private volume's mount namespace, so the closed reader runs in that candidate.
func (executor *Executor) ReadPrivateServingCertificatePin(ctx context.Context, request Request, launch Launch,
	restored RestoredEvidence, expected HandoffStorage,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	before, err := executor.ReadPrivateAccessStorage(ctx, request, launch, restored)
	if err != nil {
		return zero, err
	}
	if before != expected {
		return zero, stateError(ctx, "MySQL private certificate data directory differs from the verified candidate")
	}
	pin, err := executor.readPrivateServingCertificate(ctx, launch, before)
	if err != nil {
		return zero, err
	}
	after, err := executor.ReadPrivateAccessStorage(ctx, request, launch, restored)
	if err != nil {
		return zero, err
	}
	if before != after {
		return zero, stateError(ctx, "MySQL private certificate data directory changed")
	}
	return pin, ctx.Err()
}

// The shell keeps the captured data directory as its working directory. GNU
// dd opens only the fixed leaf with O_NOFOLLOW and O_NONBLOCK. The read is
// bounded and cannot block on an injected FIFO or follow a replaced symlink.
const readMySQLPrivateServerCertificate = `
[[ -d /var/lib/mysql && ! -L /var/lib/mysql ]]
cd -P -- /var/lib/mysql
identity() { stat --format='%d:%i' -- .; }
test "$(identity)" = "$1:$2"
file=server-cert.pem
[[ -f "$file" && ! -L "$file" ]]
metadata() { stat --format='%d:%i:%f:%h:%s:%y:%z' -- "$file"; }
before=$(metadata)
test "$(stat --format=%h -- "$file")" = 1
size=$(stat --format=%s -- "$file")
test "$size" -gt 0 && test "$size" -le "$3"
dd if="$file" iflag=nofollow,nonblock,count_bytes count="$(( $3 + 1 ))" status=none
test "$(metadata)" = "$before"
test "$(identity)" = "$1:$2"
test "$(stat --format='%d:%i' -- /var/lib/mysql)" = "$1:$2"
`

func (executor *Executor) readPrivateServingCertificate(
	ctx context.Context,
	launch Launch,
	storage HandoffStorage,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	if !dockerID.MatchString(launch.ContainerID) || !validHandoffStorage(storage, launch) {
		return zero, invalid("MySQL private certificate requires its exact Docker candidate and data volume")
	}
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: dockerCLI, Args: []string{"--host=unix:///var/run/docker.sock", "container", "exec", "--user", "0:0",
			launch.ContainerID, "/usr/bin/env", "-i", "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C",
			"/bin/bash", "-euc", readMySQLPrivateServerCertificate, "groundplane-mysql-private-certificate",
			strconv.FormatUint(
				storage.Device,
				10,
			), strconv.FormatUint(storage.Inode, 10), strconv.Itoa(mysqlServingCertificateLimit)},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Timeout: 5 * time.Second, CaptureLimitBytes: mysqlServingCertificateLimit + 1,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if err != nil || result.ExitCode != 0 || len(result.Stderr) != 0 {
		return zero, stateError(ctx, "MySQL private serving certificate could not be verified")
	}
	return parseMySQLServingCertificate(ctx, result.Stdout)
}

func parseMySQLServingCertificate(ctx context.Context, raw []byte) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	if len(raw) > mysqlServingCertificateLimit {
		return zero, stateError(ctx, "MySQL serving certificate is oversized")
	}
	raw = bytes.TrimSpace(raw)
	block, remaining := pem.Decode(raw)
	if !bytes.HasPrefix(raw, []byte("-----BEGIN CERTIFICATE-----")) ||
		block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(remaining)) != 0 {
		return zero, stateError(ctx, "MySQL serving certificate is invalid")
	}
	defer clear(block.Bytes)
	cert, err := x509.ParseCertificate(block.Bytes)
	now := time.Now()
	if err != nil || now.Before(cert.NotBefore) || !now.Before(cert.NotAfter) {
		return zero, stateError(ctx, "MySQL serving certificate is invalid or expired")
	}
	if deadline, bounded := ctx.Deadline(); bounded && !deadline.Before(cert.NotAfter) {
		return zero, stateError(ctx, "MySQL serving certificate expires during the current work")
	}
	return sha256.Sum256(cert.Raw), ctx.Err()
}
