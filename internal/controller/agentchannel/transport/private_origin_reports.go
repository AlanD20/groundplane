package transport

import "github.com/AlanD20/groundplane/internal/controller/agentchannel"

// ConfigurePrivateOrigin attaches optional destination origin result handling before startup.
func (runtime *Runtime) ConfigurePrivateOrigin(owner agentchannel.PrivateOriginReporter) {
	runtime.privateOriginReports = owner
}
