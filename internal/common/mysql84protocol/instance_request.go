package mysql84protocol

import (
	"crypto/sha256"
	"encoding/json"
	"time"
)

type InstanceToolOperation string

const (
	InstanceToolCapture InstanceToolOperation = "capture"
	InstanceToolRestore InstanceToolOperation = "restore"
)

type InstanceRuntime struct {
	ContainerID      string
	ImageID          string
	StartedAt        time.Time
	ServiceID        string
	ServerUUID       string
	DataVolume       string
	IsolationNetwork string
}

// InstanceToolRequest is the closed MySQL Shell capture or isolated load
// authority. Keep its JSON encoding stable for retained Docker labels.
type InstanceToolRequest struct {
	Operation          InstanceToolOperation
	TaskID             string
	AttemptID          string
	PointID            string
	Runtime            InstanceRuntime
	ToolImageReference string
	ToolImageID        string
	StagingVolume      string
	// Restore binds the isolated load to the authenticated selected archive.
	ExpectedCatalogInventorySHA256 string
	// Additional task-owned administrative accounts omitted for all hosts.
	ExcludedUsers []string
}

func (request InstanceToolRequest) Digest() ([sha256.Size]byte, error) {
	request.Runtime.StartedAt = request.Runtime.StartedAt.UTC()
	if len(request.ExcludedUsers) == 0 {
		request.ExcludedUsers = nil
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

// InstanceCandidateRequest binds the exact boot container image and selected
// artifact catalog. Its JSON encoding is also the Docker label authority.
type InstanceCandidateRequest struct {
	TaskID, AttemptID, PointID, ServiceID string
	ImageReference, ImageID               string
	ExpectedCatalogInventorySHA256        string
}

func (request InstanceCandidateRequest) Digest() ([sha256.Size]byte, error) {
	encoded, err := json.Marshal(request)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}
