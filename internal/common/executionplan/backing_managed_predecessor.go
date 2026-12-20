package executionplan

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

// CaptureManagedPostgresPredecessor binds the physically installed primary
// and its storage identity to both the Plan and the approved proxy transition.
func CaptureManagedPostgresPredecessor(plan backingchange.Plan, authority backingchange.ManagedEndpointAuthority,
	source backingchange.ManagedPostgresTopology,
) ([]byte, error) {
	if plan.Mode != backingchange.Managed || plan.PriorRuntime == nil {
		return nil, invalidBackingChangeDelivery()
	}
	reference, err := source.Reference(plan.PriorRuntime.ID)
	if err != nil || reference != *plan.PriorRuntime || source.Primary.ProjectID != plan.BackingProject ||
		source.Primary.EnvironmentID != plan.Environment || source.ServiceID != plan.Service ||
		plan.PriorVolume != source.Primary.DataVolumeID || authority.OriginalVolumeKey != source.Primary.DataVolumeKey ||
		authority.HostID != source.HostID || !authority.Proxy.StartedAt.Equal(source.Proxy.StartedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	authority.Proxy.StartedAt = source.Proxy.StartedAt
	if authority.Proxy != source.Proxy || authority.ConsumerNetwork != source.ConsumerNetwork ||
		authority.ConsumerEndpointID != source.ConsumerEndpointID || authority.ConsumerIP != source.ConsumerIP ||
		authority.UpstreamNetwork != source.UpstreamNetwork || authority.Transition.Before != source.Route ||
		authority.Transition.Port != source.Port || authority.Transition.After.Upstream != source.SpareIP ||
		authority.CandidateRenderGeneration != source.RenderGeneration+1 {
		return nil, invalidBackingChangeDelivery()
	}
	encoded, err := json.Marshal(source)
	if err != nil || len(encoded) > maximumBackingPredecessorBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return encoded, nil
}

func OpenManagedPostgresPredecessor(plan backingchange.Plan, authority backingchange.ManagedEndpointAuthority,
	encoded []byte,
) (backingchange.ManagedPostgresTopology, error) {
	var zero, source backingchange.ManagedPostgresTopology
	if len(encoded) == 0 || len(encoded) > maximumBackingPredecessorBytes || json.Unmarshal(encoded, &source) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := CaptureManagedPostgresPredecessor(plan, authority, source)
	if err != nil || !bytes.Equal(canonical, encoded) {
		return zero, invalidBackingChangeDelivery()
	}
	return source, nil
}
