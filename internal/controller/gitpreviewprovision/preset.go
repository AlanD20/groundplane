package gitpreviewprovision

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
)

func (adapter *Adapter) preset(ctx context.Context, operation gitpreview.GenerationOperation,
	stage gitpreview.Stage,
) (gitpreviewpreset.Preset, []keyvalue.Condition, error) {
	identity := operation.Identity
	ownerMatches := (identity.Connection.Kind == ids.KindTenant && identity.Connection.ID == identity.TenantID) ||
		(identity.Connection.Kind == ids.KindProject && identity.Connection.ID == identity.ProjectID)
	if operation.Generation == 0 || !ownerMatches || !dnsname.Valid(operation.Profile.Hostname) ||
		!strings.HasPrefix(
			operation.IdempotencyKey,
			"pr-preview."+string(stage)+".",
		) || len(operation.Conditions) == 0 ||
		ids.Validate(
			ids.KindTenant,
			identity.TenantID,
		) != nil || ids.Validate(ids.KindProject, identity.ProjectID) != nil ||
		ids.Validate(githubconnection.IDKind, identity.ConnectionID) != nil ||
		identity.InstallationID <= 0 || identity.RepositoryID <= 0 || identity.Number <= 0 {
		return gitpreviewpreset.Preset{}, nil, conflict("Preview provisioning authority is invalid")
	}
	preset, guards, err := adapter.presets.ReadReviewedPreset(
		ctx,
		identity.TenantID,
		identity.ProjectID,
		operation.Profile.PresetID,
	)
	if err != nil {
		return gitpreviewpreset.Preset{}, nil, err
	}
	if len(guards) == 0 ||
		!slices.ContainsFunc(guards, func(c keyvalue.Condition) bool { return !c.Prefix && c.ModRevision > 0 }) {
		return gitpreviewpreset.Preset{}, nil, conflict("Reviewed preview preset evidence is missing")
	}
	id, err := preset.ID()
	if err != nil {
		return gitpreviewpreset.Preset{}, nil, err
	}
	if id != operation.Profile.PresetID {
		return gitpreviewpreset.Preset{}, nil, conflict("Reviewed preview preset digest changed")
	}
	return preset, append(slices.Clone(operation.Conditions), guards...), nil
}

func serviceInput(preset gitpreviewpreset.Preset, environmentID string) api.ServiceCreate {
	return api.ServiceCreate{
		EnvironmentID: environmentID, Name: workloadName, Image: preset.Image, Zones: []string{workloadName},
		Strategy: "recreate", OnFailure: api.OnFailureSwitchBack, Replicas: 1, Restart: "unless-stopped",
		Expose: []string{fmt.Sprint(preset.Port)},
		Resources: api.ServiceResources{
			Mem:  fmt.Sprintf("%dm", preset.MemoryMiB),
			CPUs: float64(preset.CPUMillicore) / 1000,
		},
		Healthcheck: api.ServiceHealthcheck{
			Test: []string{"CMD", "curl", "--fail", "--silent", "--show-error", "--max-time", "2",
				fmt.Sprintf("http://127.0.0.1:%d%s", preset.Port, preset.HealthPath)},
			Interval: "5s", Timeout: "3s", Retries: 6,
		},
	}
}
