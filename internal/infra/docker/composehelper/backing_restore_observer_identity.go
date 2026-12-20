package composehelper

import (
	"bufio"
	"io"
	"path"
	"strings"
)

// Docker mounts the Agent's hostname and hosts files from its container
// directory. The kernel exposes those bind roots inside the Agent even when
// its configured hostname differs from the container ID.
func postgresRollbackObserverContainer(mounts io.Reader) (string, error) {
	var hostname, hosts string
	scanner := bufio.NewScanner(mounts)
	scanner.Buffer(make([]byte, 4096), 256*1024)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 10 {
			return "", invalidPostgresRollbackOriginalReadback()
		}
		var destination *string
		switch fields[4] {
		case "/etc/hostname":
			destination = &hostname
		case "/etc/hosts":
			destination = &hosts
		default:
			continue
		}
		root := fields[3]
		parent := path.Dir(root)
		if *destination != "" || !path.IsAbs(root) || path.Clean(root) != root ||
			path.Base(root) != path.Base(fields[4]) || path.Base(path.Dir(parent)) != "containers" ||
			!validComponentContainerID(path.Base(parent)) {
			return "", invalidPostgresRollbackOriginalReadback()
		}
		*destination = parent
	}
	if scanner.Err() != nil || hostname == "" || hosts != hostname {
		return "", invalidPostgresRollbackOriginalReadback()
	}
	return path.Base(hostname), nil
}
