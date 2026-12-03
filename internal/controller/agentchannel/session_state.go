package agentchannel

import (
	"context"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type sessionState struct {
	remotePeer            *remoteSession
	processAuthentication ProcessAuthentication
	workExecutor          workexecution.Identity
	generation            uint64
	fence                 uint64
	online                bool
	assignmentsStopped    bool
	revoked               bool
	lastReady             time.Time
	readyReported         bool
	remoteGitImage        remoteGitImageReadiness
	capacity              int32
	version               string
	source                buildversion.BuildProvenance
	cancel                context.CancelFunc
	dispatchWake          chan struct{}
	sendPermit            chan struct{}
	sendFence             chan struct{}
	sendFenced            bool
	done                  <-chan struct{}
	logCommands           chan logCommand
	terminalCommands      chan terminalCommand
	offline               chan struct{}
	offlineOnce           sync.Once
	imageCounter          ids.ImageCorrelationCounter
	imageCommands         chan *imageCommand
	activeImage           *imageCommand
	observationCommands   chan *observationCommand
	activeObservation     *observationCommand
	monitoringCommands    chan *monitoringCommand
	activeMonitoring      *monitoringCommand
	backingAccessCommands chan *backingAccessCommand
	activeBackingAccess   *backingAccessCommand
	dnsCheckCommands      chan *dnsCheckCommand
	activeDNSCheck        *dnsCheckCommand
	edgeCheckCommands     chan *edgeCheckCommand
	activeEdgeCheck       *edgeCheckCommand
	quiescenceCommands    chan *executionQuiescenceCommand
	activeQuiescence      *executionQuiescenceCommand
	operatorDiskReady     bool
	operatorDiskCommands  chan *operatorDiskCommand
	activeOperatorDisk    *operatorDiskCommand
	operatorCommandReady  bool
	operatorCommandEvents chan operatorHostCommandEvent
	activeOperatorCommand *operatorHostCommand
}

func newSessionState(
	ctx context.Context,
	cancel context.CancelFunc,
	generation, fence uint64,
	stopped bool,
) *sessionState {
	sendPermit := make(chan struct{}, 1)
	sendPermit <- struct{}{}
	state := &sessionState{
		generation: generation, fence: fence, online: true, assignmentsStopped: stopped,
		cancel: cancel, dispatchWake: make(chan struct{}, 1), sendPermit: sendPermit,
		sendFence: make(chan struct{}), done: ctx.Done(),
		logCommands: make(chan logCommand), imageCommands: make(chan *imageCommand),
		terminalCommands: make(chan terminalCommand),
		imageCounter:     ids.NewImageCorrelationCounter(), offline: make(chan struct{}),
		observationCommands:   make(chan *observationCommand),
		monitoringCommands:    make(chan *monitoringCommand),
		backingAccessCommands: make(chan *backingAccessCommand),
		dnsCheckCommands:      make(chan *dnsCheckCommand),
		edgeCheckCommands:     make(chan *edgeCheckCommand),
		quiescenceCommands:    make(chan *executionQuiescenceCommand),
		operatorDiskCommands:  make(chan *operatorDiskCommand),
		operatorCommandEvents: make(chan operatorHostCommandEvent),
	}
	if stopped {
		state.fenceAssignmentSendsLocked()
	}
	return state
}
