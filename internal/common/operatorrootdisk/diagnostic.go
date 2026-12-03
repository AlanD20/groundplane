// Package operatorrootdisk defines the fixed host root capacity diagnostic.
package operatorrootdisk

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/oklog/ulid/v2"
)

const (
	Header               = "gp-operator-root-disk"
	Version              = "1"
	Timeout              = 12 * time.Second
	MaximumEnvelopeBytes = 512
)

type Usage struct {
	Size uint64
	Used uint64
	Free uint64
}

func ValidRequestID(value string) bool {
	id, err := ulid.ParseStrict(value)
	return err == nil && value == id.String()
}

func Matches(request *agentpb.OperatorRootDiskRequest, identity remotehost.Identity) bool {
	return identity.Valid() &&
		ValidRequestID(request.GetRequestId()) &&
		request.GetHostId() == identity.HostID &&
		request.GetAgentId() == identity.AgentID &&
		request.GetEnrollmentGeneration() == identity.Generation &&
		len(request.ProtoReflect().GetUnknown()) == 0
}

func (usage Usage) Valid() bool {
	return usage.Size > 0 && usage.Used <= usage.Size && usage.Free <= usage.Size-usage.Used
}

func (usage Usage) Output() string {
	var percent float64
	if usage.Used+usage.Free != 0 {
		percent = math.Ceil(100 * float64(usage.Used) / float64(usage.Used+usage.Free))
	}
	return fmt.Sprintf("%-10s %-10s %-10s %-5s %s\n%-10s %-10s %-10s %-5s /\n",
		"Size", "Used", "Avail", "Use%", "Mounted on",
		humanSize(usage.Size), humanSize(usage.Used), humanSize(usage.Free), fmt.Sprintf("%.0f%%", percent))
}

func humanSize(bytes uint64) string {
	value := float64(bytes)
	for _, unit := range []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"} {
		if value < 1024 || unit == "EiB" {
			return strings.TrimSuffix(fmt.Sprintf("%.1f", value), ".0") + " " + unit
		}
		value /= 1024
	}
	return ""
}
