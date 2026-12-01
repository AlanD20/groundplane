package repositorybuilder

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

func (builder *Builder) mappingHelperPath() string {
	return filepath.Join(filepath.Dir(builder.config.Buildkitd), "idmap")
}

func trustedMappingHelpers(path string, group uint32) bool {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path || !trustedParents(filepath.Dir(path)) {
		return false
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || !mappingHelperOwner(info, group) {
		return false
	}
	return trustedMappingHelper(filepath.Join(path, "newuidmap"), group, unix.CAP_SETUID) &&
		trustedMappingHelper(filepath.Join(path, "newgidmap"), group, unix.CAP_SETGID)
}

func trustedMappingHelper(path string, group uint32, capability uint32) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || !mappingHelperOwner(info, group) {
		return false
	}
	var filesystem unix.Statfs_t
	if err := unix.Statfs(path, &filesystem); err != nil || filesystem.Flags&unix.ST_NOSUID != 0 {
		return false
	}
	// The stock setuid helpers change the effective UID before opening the
	// builder's proc inode. A file capability keeps the builder's UID and
	// grants only the capability needed to write its assigned namespace map.
	var attributes [20]byte
	length, err := unix.Lgetxattr(path, "security.capability", attributes[:])
	return err == nil && length == len(attributes) &&
		binary.LittleEndian.Uint32(attributes[0:4]) == 0x02000001 && // VFS revision 2, effective
		binary.LittleEndian.Uint32(attributes[4:8]) == 1<<capability && // lower permitted capability word
		binary.LittleEndian.Uint32(attributes[8:12]) == 0 && // lower inheritable capability word
		binary.LittleEndian.Uint64(attributes[12:20]) == 0 // upper permitted and inheritable words
}

func mappingHelperOwner(info os.FileInfo, group uint32) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == 0 && stat.Gid == group &&
		info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky|os.ModePerm) == 0o750
}
