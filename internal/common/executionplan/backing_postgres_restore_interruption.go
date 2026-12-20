package executionplan

import (
	"crypto/sha256"
	"time"
)

// InterruptedPostgresCandidateReadback binds proven absence of the private
// candidate and its stages to one committed pre-fence cleanup grant.
type InterruptedPostgresCandidateReadback struct {
	ForwardAttemptID       string
	RecoveryPointID        string
	CandidateGrantRevision int64
	CleanupGrantRevision   int64
	RetainedContainerID    string
	CandidateStageVolume   string
	SourceRecoveryKey      [sha256.Size]byte
	ObservedAt             time.Time
}

// DormantPostgresRetirementReadback binds proven absence of the adopted
// candidate container and volume to the verified pre-fence candidate.
type DormantPostgresRetirementReadback struct {
	ForwardAttemptID                  string
	VerifiedRevision, CleanupRevision int64
	ContainerID, VolumeID, DockerName string
	Device, Inode                     uint64
	ObservedAt                        time.Time
}

// InterruptedAdoptedPostgresReadback records the retirement of the exact
// private candidate and both stages as well as the adopted runtime.
type InterruptedAdoptedPostgresReadback struct {
	InterruptedPostgresCandidateReadback
	Adopted DormantPostgresRetirementReadback
}
