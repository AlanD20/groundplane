package executionplan

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

// MySQLFinalDataObservation identifies the unchanged adopted dataset and its
// dormant serving container. It grants no Docker authority.
type MySQLFinalDataObservation struct {
	Candidate        DormantBackingCandidate         `json:"candidate"`
	ConsumerDockerID string                          `json:"consumer_docker_id"`
	Storage          backingchange.MySQLFenceStorage `json:"storage"`
	CatalogSHA256    [sha256.Size]byte               `json:"catalog_sha256"`
	TreeSHA256       [sha256.Size]byte               `json:"tree_sha256"`
	Bytes            uint64                          `json:"bytes"`
	Entries          uint64                          `json:"entries"`
}

func (observation MySQLFinalDataObservation) Validate() error {
	if _, err := observation.Candidate.Generation(); err != nil {
		return err
	}
	bridge, err := hex.DecodeString(observation.ConsumerDockerID)
	if err != nil || len(bridge) != sha256.Size || hex.EncodeToString(bridge) != observation.ConsumerDockerID ||
		!observation.Storage.Valid() || observation.Storage.Device != observation.Candidate.DataDevice ||
		observation.Storage.Inode != observation.Candidate.DataInode || observation.CatalogSHA256 == ([sha256.Size]byte{}) ||
		observation.TreeSHA256 == ([sha256.Size]byte{}) || observation.Bytes == 0 || observation.Entries == 0 {
		return invalidBackingChangeDelivery()
	}
	return nil
}
