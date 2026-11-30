package agentchannel

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (s *Session) recordChannelReady(at time.Time, ready *agentpb.Ready, source buildversion.BuildProvenance,
	managedGit bool, pullIntervalSeconds int32,
) error {
	if managedGit {
		return s.recordRemoteGitImageReady(at, ready.Capacity, ready.Version, source, pullIntervalSeconds)
	}
	return s.RecordReady(at, ready.Capacity, ready.Version, source)
}

type remoteGitImageReadiness struct {
	enrollment remotehost.Authorization
	expires    time.Time
}

func (s *Session) recordRemoteGitImageReady(at time.Time, capacity int32, version string,
	source buildversion.BuildProvenance, pullIntervalSeconds int32,
) error {
	if s.remote == nil || !s.remote.initial.Identity.Valid() || s.remote.initial.Identity.AgentID != s.agentID ||
		s.remote.initial.Identity.Generation != s.state.generation || s.remote.initial.HostRevision <= 0 ||
		pullIntervalSeconds <= 0 {
		return errs.New(errs.KindStateConflict, "managed Git Fetch requires authenticated remote Agent readiness")
	}
	window := max(30*time.Second, 3*time.Duration(pullIntervalSeconds)*time.Second)
	return s.recordReady(at, capacity, version, source, remoteGitImageReadiness{
		enrollment: s.remote.initial, expires: at.Add(window),
	})
}

// ManagedGitImageEnrollment identifies the exact ready enrollment cohort for
// joining its Agent readiness with an independent Docker registry probe.
func (r *Registry) ManagedGitImageEnrollment(
	hostID, agentID string, processGeneration [16]byte,
) (remotehost.Authorization, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	state := r.agents[agentID]
	if state == nil || !state.online || state.revoked || closed(state.done) || !state.readyReported ||
		state.assignmentsStopped || r.assignmentsPausedLocked(agentID, state.generation) ||
		processGeneration == ([16]byte{}) || processGeneration != state.processAuthentication.ProcessGeneration {
		return remotehost.Authorization{}, false
	}
	ready := state.remoteGitImage
	now := time.Now()
	identity := remotehost.Identity{HostID: hostID, AgentID: agentID, Generation: state.generation}
	if ready.enrollment.Identity != identity ||
		state.lastReady.IsZero() || now.Before(state.lastReady) ||
		!now.Before(ready.expires) {
		return remotehost.Authorization{}, false
	}
	return ready.enrollment, true
}
