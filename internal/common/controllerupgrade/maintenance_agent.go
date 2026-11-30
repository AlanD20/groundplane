package controllerupgrade

import (
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MaintenanceAgent identifies only the existing local Agent container the
// repair worker was authorized to start. It contains no credential material.
type MaintenanceAgent struct {
	ContainerID          string `json:"container_id"`
	ImageID              string `json:"image_id"`
	Image                string `json:"image"`
	AgentID              string `json:"agent_id"`
	VolumeRoot           string `json:"volume_root"`
	CredentialGeneration uint64 `json:"credential_generation"`
}

func (agent MaintenanceAgent) Validate() error {
	if len(agent.ContainerID) != 64 || strings.ToLower(agent.ContainerID) != agent.ContainerID ||
		!Digest(agent.ImageID).Valid() || !imageref.IsDigestPinned(agent.Image) ||
		ids.Validate(ids.KindAgent, agent.AgentID) != nil || agent.CredentialGeneration == 0 ||
		environmentpath.ValidateRoot(agent.VolumeRoot) != nil {
		return errs.New(errs.KindValidationFailed, "Controller maintenance Agent identity is invalid")
	}
	if _, err := hex.DecodeString(agent.ContainerID); err != nil {
		return errs.New(errs.KindValidationFailed, "Controller maintenance container ID is invalid")
	}
	return nil
}
