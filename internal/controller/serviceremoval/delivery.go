// Package serviceremoval coordinates captured runtime removal and subsequent
// Service definition settlement. It does not rebuild runtime from desired state.
package serviceremoval

import (
	"github.com/AlanD20/groundplane/internal/controller/servicelifecycle"
	"github.com/AlanD20/groundplane/internal/infra/etcd/serviceremovalwork"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BuildHostInput uses the same bounded member-removal machine contract as
// Destroy runtime. The Service-removal owner additionally requires definition
// settlement; a host receipt alone cannot complete the visible action.
func BuildHostInput(input serviceremovalwork.Input) (*agentpb.ServiceLifecycleWorkInput, error) {
	if err := input.Validate(); err != nil {
		return nil, err
	}
	if input.Runtime == nil {
		return nil, errs.New(errs.KindStateConflict, "undeployed Service removal has no host work")
	}
	ref, err := input.Reference()
	if err != nil {
		return nil, err
	}
	return servicelifecycle.BuildCapturedDestroy(input.TaskID, input.WorkItemID, input.CreatedAt, ref, *input.Runtime)
}
