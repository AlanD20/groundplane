package environmentprojection

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func ValidateEnvironmentNormalizedCompose(value []byte) error {
	if len(value) == 0 || len(value) > EnvironmentBlueprintProjectionMaxBytes {
		return errs.New(errs.KindValidationFailed, "Environment normalized authored Compose is missing or oversized")
	}
	var document yaml.Node
	if yaml.Unmarshal(value, &document) != nil || len(document.Content) != 1 ||
		document.Content[0].Kind != yaml.MappingNode {
		return errs.New(errs.KindValidationFailed, "Environment normalized authored Compose is invalid")
	}
	return nil
}

func validateEnvironmentServiceExtensions(
	serviceNames []string,
	extensions map[string]core.ServiceExtensionSpec,
) error {
	services := make(map[string]struct{}, len(serviceNames))
	for _, name := range serviceNames {
		services[name] = struct{}{}
	}
	for name, extension := range extensions {
		if _, exists := services[name]; !exists {
			return errs.New(errs.KindValidationFailed, "Environment Service extension target is absent")
		}
		if extension.Release != nil {
			if extension.Release.RollingReplicaTimeoutSeconds > 86400 {
				return errs.New(
					errs.KindValidationFailed,
					"Environment Service rolling replica timeout exceeds 86400 seconds",
				)
			}
			switch extension.Release.DefaultStrategy {
			case "", core.StrategyBlueGreen, core.StrategyRecreate, core.StrategyRolling:
			default:
				return errs.New(errs.KindValidationFailed, "Environment Service release strategy is invalid")
			}
			switch extension.Release.OnFailure {
			case "", core.OnFailureSwitchBack, core.OnFailureLeaveActive:
			default:
				return errs.New(errs.KindValidationFailed, "Environment Service release failure policy is invalid")
			}
		}
	}
	for _, phase := range []core.ServiceLifecyclePhase{
		core.ServiceLifecycleStart,
		core.ServiceLifecycleDeploy,
		core.ServiceLifecycleRollback,
	} {
		if _, err := core.BuildServiceDependencyPhasePlan(serviceNames, extensions, phase); err != nil {
			return errs.Wrap(errs.KindValidationFailed, err)
		}
	}
	return nil
}

func validateEnvironmentProjectionArtifact(
	projection EnvironmentComposeProjection,
	kind environmentArtifactKind,
) error {
	if len(projection.ComposeArtifact) == 0 ||
		len(projection.ComposeArtifact) > EnvironmentBlueprintProjectionMaxBytes {
		return errs.New(errs.KindValidationFailed, "Environment normalized Compose artifact is missing or oversized")
	}
	artifact := &agentpb.ComposeArtifact{}
	if err := (proto.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(
		projection.ComposeArtifact,
		artifact,
	); err != nil {
		return errs.New(errs.KindValidationFailed, "Environment normalized Compose artifact is invalid")
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil || !bytes.Equal(canonical, projection.ComposeArtifact) {
		return errs.New(errs.KindValidationFailed, "Environment normalized Compose artifact is not canonical")
	}
	if recordcodec.ValidateID(ids.KindConfig, artifact.GetArtifactId()) != nil ||
		artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		artifact.GetOwnerId() != projection.EnvironmentID || artifact.GetAuthorizedVolumeDir() == "" ||
		len(artifact.GetCanonicalYaml()) == 0 || len(artifact.GetYamlSha256()) != sha256.Size {
		return errs.New(errs.KindValidationFailed, "Environment normalized Compose artifact identity is invalid")
	}
	digest := sha256.Sum256(artifact.GetCanonicalYaml())
	if subtle.ConstantTimeCompare(digest[:], artifact.GetYamlSha256()) != 1 {
		return errs.New(errs.KindValidationFailed, "Environment normalized Compose artifact digest is invalid")
	}
	expectedServices := make(map[string]environmentArtifactServiceIdentity, len(projection.DesiredServices))
	for _, service := range projection.DesiredServices {
		expectedServices[service.Desired.ID] = environmentArtifactServiceIdentity{
			name: service.Desired.Name, renderGeneration: projection.RenderGeneration,
			capturedRuntime: kind == EnvironmentArtifactCapturedRuntime,
		}
	}
	if projection.ManagedPostgresProvision != nil {
		plan, err := validateManagedPostgresProvisionProjection(projection)
		if err != nil {
			return err
		}
		delete(expectedServices, plan.ServiceID)
		expectedServices[plan.PrimaryID] = environmentArtifactServiceIdentity{
			name: "gp-db-instance-" + strings.ToLower(plan.PrimaryID),
		}
		expectedServices[plan.ProxyID] = environmentArtifactServiceIdentity{
			name: "gp-db-proxy-" + strings.ToLower(plan.ProxyID),
		}
	}
	boundPostgresVolumes := false
	if source := projection.BackingRuntime; source != nil && source.ManagedRollback != nil {
		original := source.ManagedRollback.Assignment.Original
		if !matchesManagedRollbackProjection(projection, original) {
			return invalidBackingRuntime()
		}
		if len(projection.Volumes) > 1 {
			primary := original.Primary
			if err := ValidateManagedPostgresVolumeProjection(projection, artifact, primary.ServiceID, primary.DataVolumeID,
				primary.DataVolumeKey, true); err != nil {
				return err
			}
			boundPostgresVolumes = true
		}
		delete(expectedServices, original.ServiceID)
		expectedServices[original.Primary.ServiceID] = environmentArtifactServiceIdentity{
			name: original.Primary.ComposeName,
		}
		for _, service := range artifact.GetServices() {
			if service.GetServiceId() == original.Proxy.ServiceID {
				expectedServices[original.Proxy.ServiceID] = environmentArtifactServiceIdentity{
					name: original.Proxy.ComposeName,
				}
			}
		}
	} else if len(projection.DesiredServices) == 1 && len(projection.Volumes) > 0 && len(artifact.GetServices()) == 1 {
		// The native replacement runs beside the predecessor until fencing.
		// Its physical name follows its exact volume, while the authored
		// logical Service name and stable identity stay in the projection.
		service, volume := projection.DesiredServices[0], projection.Volumes[0]
		workload := artifact.GetServices()[0]
		if len(projection.Volumes) > 1 && service.Desired.Adapter == "postgres" &&
			service.Desired.AdapterVersion == "16" && workload.GetServiceId() == service.Desired.ID {
			for _, candidate := range projection.Volumes {
				if candidate.Key != "db-"+strings.ToLower(candidate.ID) || workload.GetComposeName() != "instance-"+candidate.Key {
					continue
				}
				if err := ValidateDirectPostgresVolumeProjection(projection, artifact, candidate.ID, candidate.Key); err != nil {
					return err
				}
				volume, boundPostgresVolumes = candidate, true
				break
			}
		}
		replaceable := service.Desired.Adapter == "postgres" || service.Desired.Adapter == "mysql" && service.Desired.AdapterVersion == "8.4"
		if (len(projection.Volumes) == 1 || boundPostgresVolumes) &&
			service.BackingNetworkID != "" && replaceable && workload.GetServiceId() == service.Desired.ID &&
			volume.Key == "db-"+strings.ToLower(volume.ID) && workload.GetComposeName() == "instance-"+volume.Key {
			identity := expectedServices[service.Desired.ID]
			identity.name = workload.GetComposeName()
			expectedServices[service.Desired.ID] = identity
		} else if service.BackingNetworkID != "" && service.Desired.Adapter == "postgres" && service.Desired.AdapterVersion == "16" &&
			workload.GetServiceId() != service.Desired.ID &&
			managedPostgresArtifactIdentity(workload, projection.RenderGeneration) {
			if len(projection.Volumes) > 1 {
				if err := validateManagedPostgresCandidateVolumeProjection(projection, artifact, workload.GetServiceId()); err != nil {
					return err
				}
				boundPostgresVolumes = true
			} else if len(service.Desired.Mounts) != 1 || service.Desired.Mounts[0].Volume != volume.ID || service.Desired.Mounts[0].RO {
				return invalidPostgresVolumeProjection()
			}
			// Managed restore and adoption use a derived physical Service ID.
			// Adoption preserves the original named Volume, including its key.
			identity := expectedServices[service.Desired.ID]
			identity.name = workload.GetComposeName()
			delete(expectedServices, service.Desired.ID)
			expectedServices[workload.GetServiceId()] = identity
		}
	}
	for _, component := range projection.Components {
		if !component.Desired.Enabled {
			continue
		}
		for _, serviceID := range component.Runtime.GeneratedServices {
			expected := expectedServices[serviceID]
			if expected.componentID != "" {
				return errs.New(
					errs.KindValidationFailed,
					"Environment normalized Compose Service identity is duplicated",
				)
			}
			expected.componentID = component.Desired.ID
			expectedServices[serviceID] = expected
		}
	}
	if !boundPostgresVolumes && len(artifact.GetVolumes()) != len(projection.Volumes) {
		return errs.New(errs.KindValidationFailed, "Environment normalized Compose artifact coverage is incomplete")
	}
	if err := validateEnvironmentArtifactServices(artifact, expectedServices); err != nil {
		return err
	}
	if boundPostgresVolumes {
		// PGDATA and all mounted named Volumes were checked together above.
		return nil
	}
	volumes := make(map[string]string, len(artifact.GetVolumes()))
	for _, volume := range artifact.GetVolumes() {
		if volume == nil {
			return errs.New(errs.KindValidationFailed, "Environment normalized Compose Volume is invalid")
		}
		if _, duplicate := volumes[volume.GetVolumeId()]; duplicate {
			return errs.New(errs.KindValidationFailed, "Environment normalized Compose Volume is duplicated")
		}
		volumes[volume.GetVolumeId()] = volume.GetComposeName()
	}
	for _, identity := range projection.Volumes {
		if volumes[identity.ID] != identity.Key {
			return errs.New(errs.KindValidationFailed, "Environment normalized Compose Volume identity changed")
		}
	}
	return nil
}

func managedPostgresArtifactIdentity(workload *agentpb.ComposeService, generation uint64) bool {
	if workload == nil || workload.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED ||
		workload.GetComposeName() != "gp-db-instance-"+strings.ToLower(workload.GetServiceId()) {
		return false
	}
	planID, actualGeneration, valid := historicalArtifactIdentity(workload,
		environmentArtifactServiceIdentity{renderGeneration: generation, capturedRuntime: true})
	if !valid || actualGeneration != generation {
		return false
	}
	serviceID, _, err := backingchange.ManagedPostgresCandidateIDs(planID)
	return err == nil && workload.GetServiceId() == serviceID
}
