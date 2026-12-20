package backingprovision

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumManagedPostgresTopologyBytes = 16 * 1024

// ManagedPostgresCompletionEnvelopeBytes covers the complete bounded Envoy
// observation, topology, attempt identity, and Agent message wrapper.
const ManagedPostgresCompletionEnvelopeBytes = maximumManagedPostgresTopologyBytes + serviceproxy.MaximumObservationBytes + 4096

func DecodeManagedPostgresCompletion(message *agentpb.ManagedPostgresProvisionCompletion, inputID string) (
	backingchange.ManagedPostgresTopology, workexecution.Input, error,
) {
	var topology backingchange.ManagedPostgresTopology
	raw := message.GetTopology()
	readback := message.GetEnvoyReadback()
	if len(raw) == 0 || len(raw) > maximumManagedPostgresTopologyBytes ||
		len(readback) == 0 || len(readback) > serviceproxy.MaximumObservationBytes ||
		json.Unmarshal(raw, &topology) != nil {
		return backingchange.ManagedPostgresTopology{}, workexecution.Input{}, invalidManagedPostgresProvision()
	}
	canonical, err := json.Marshal(topology)
	if err != nil || !bytes.Equal(raw, canonical) {
		return backingchange.ManagedPostgresTopology{}, workexecution.Input{}, invalidManagedPostgresProvision()
	}
	proof, err := backingchange.CaptureManagedPostgresInstallationEvidence(topology, inputID, readback)
	return topology, proof, err
}

func EncodeManagedPostgresCompletion(topology backingchange.ManagedPostgresTopology, inputID string, readback []byte) (
	*agentpb.ManagedPostgresProvisionCompletion, workexecution.Input, error,
) {
	proof, err := backingchange.CaptureManagedPostgresInstallationEvidence(topology, inputID, readback)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	raw, err := json.Marshal(topology)
	if err != nil {
		return nil, workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	if len(raw) > maximumManagedPostgresTopologyBytes {
		return nil, workexecution.Input{}, invalidManagedPostgresProvision()
	}
	return &agentpb.ManagedPostgresProvisionCompletion{Topology: raw, EnvoyReadback: bytes.Clone(readback)}, proof, nil
}
