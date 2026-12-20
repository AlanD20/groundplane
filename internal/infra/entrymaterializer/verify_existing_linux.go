//go:build linux

package entrymaterializer

import (
	"context"
	"crypto/rand"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"golang.org/x/sys/unix"
)

// VerifyExistingGeneratedEnvironment reads the Environment's existing generated
// dotenv file under the configured host VolumeRoot. The caller supplies only
// its previously approved length and digest. No plaintext leaves the verifier.
func VerifyExistingGeneratedEnvironment(ctx context.Context, volumeRoot, volumeDir string,
	length uint64, digest entrymaterialization.Digest,
) error {
	return verifyExistingGeneratedEnvironment(ctx, volumeRoot, volumeDir, length, digest, 0, 0)
}

func verifyExistingGeneratedEnvironment(ctx context.Context, volumeRoot, volumeDir string,
	length uint64, digest entrymaterialization.Digest, uid, gid uint32,
) (result error) {
	if err := contextError(ctx); err != nil {
		return err
	}
	scope, err := environmentpath.Parse(volumeRoot, volumeDir)
	if err != nil {
		return err
	}
	if length > entrymaterialization.MaximumContentBytes {
		return configurationMismatch()
	}
	destination, err := entrymaterialization.GeneratedEnvDestination(scope.EnvironmentID, "")
	if err != nil {
		return err
	}
	ops := productionLinuxOps()
	rootFD, err := ops.openat2(unix.AT_FDCWD, volumeRoot, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return wrapSystemError("open configured verification root", err)
	}
	cleanup := context.WithoutCancel(ctx)
	defer func() {
		result = closeBeforeReturn(cleanup, ops, rootFD, result, "close configured verification root")
	}()
	relative := strings.TrimPrefix(volumeDir, volumeRoot+"/")
	environmentFD, err := openDirectoryAt(ctx, ops, rootFD, relative)
	if err != nil {
		return wrapSystemError("open Environment verification directory", err)
	}
	materializer, err := newOwnedMaterializer(ctx, environmentFD, rand.Reader, uid, gid, ops)
	if err != nil {
		return rejectRoot(cleanup, ops, environmentFD, err)
	}
	defer func() { result = preferCleanupError(result, materializer.close(cleanup)) }()
	if err := materializer.verifyFile(ctx, verificationFile{
		destination: destination, uid: uid, gid: gid, mode: uint32(entrymaterialization.ModePrivate),
		length: length, digest: digest, readFlags: unix.O_NOATIME,
	}); err != nil {
		return err
	}
	namedFD, err := openDirectoryAt(ctx, ops, rootFD, relative)
	if err != nil {
		return wrapSystemError("reopen Environment verification directory", err)
	}
	defer func() {
		result = closeBeforeReturn(cleanup, ops, namedFD, result, "close named Environment verification directory")
	}()
	var bound, named unix.Stat_t
	if err := unix.Fstat(environmentFD, &bound); err != nil {
		return wrapSystemError("inspect verified Environment directory", err)
	}
	if err := unix.Fstat(namedFD, &named); err != nil {
		return wrapSystemError("inspect named Environment directory", err)
	}
	if !sameVerificationStat(bound, named) {
		return configurationMismatch()
	}
	return nil
}
