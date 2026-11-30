package component

import (
	"context"
	componentrecord "github.com/AlanD20/groundplane/internal/infra/etcd/components"

	"github.com/AlanD20/groundplane/internal/core"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"gopkg.in/yaml.v3"
)

func (service *MutationService) environmentComponentConfig(
	ctx context.Context,
	desired componentrecord.DesiredRecord,
	input apiTypes.ComponentConfigMutationInput,
	idempotencyKey string,
) (apiTypes.ComponentConfig, error) {
	if err := input.Validate(); err != nil {
		return apiTypes.ComponentConfig{}, errs.New(errs.KindValidationFailed, err.Error())
	}
	if desired.Kind.IsEnvironmentProxy() {
		if input.Envoy != nil {
			return apiTypes.ComponentConfig{Envoy: &apiTypes.EnvoyComponentConfig{
				ZoneIDs: append([]string(nil), input.Envoy.ZoneIDs...), Alias: input.Envoy.Alias,
			}}, nil
		}
		if input.Caddy != nil {
			return apiTypes.ComponentConfig{Caddy: &apiTypes.CaddyComponentConfig{
				ZoneIDs:           append([]string(nil), input.Caddy.ZoneIDs...),
				CaddyfileTemplate: input.Caddy.CaddyfileTemplate, Alias: input.Caddy.Alias,
			}}, nil
		}
	}
	if desired.Kind == core.ComponentKindEdgeCloudflare {
		if input.CloudflareTunnel != nil {
			credential := input.CloudflareTunnel.Credential
			names := core.CanonicalTunnelPublicHostnames(input.CloudflareTunnel.PublicHostnames)
			if credential.Mode == "environment" {
				return apiTypes.ComponentConfig{
					CloudflareTunnel: &apiTypes.CloudflareTunnelComponentConfig{
						ZoneIDs:         append([]string(nil), input.CloudflareTunnel.ZoneIDs...),
						TokenEntry:      credential.TokenEntry,
						PublicHostnames: names,
					},
				}, nil
			}
			secretID, err := service.credentials.ResolveCredentialReference(ctx, desired.OwnerID,
				OpaqueSecretReferenceInput{Mode: credential.Mode, SecretID: credential.SecretID,
					Name: credential.SecretName, Value: credential.Token}, idempotencyKey)
			if err != nil {
				return apiTypes.ComponentConfig{}, err
			}
			return apiTypes.ComponentConfig{CloudflareTunnel: &apiTypes.CloudflareTunnelComponentConfig{
				ZoneIDs: append(
					[]string(nil),
					input.CloudflareTunnel.ZoneIDs...), SecretID: secretID, PublicHostnames: names,
			}}, nil
		}
	}
	return apiTypes.ComponentConfig{}, errs.New(
		errs.KindValidationFailed,
		"Component config does not match its implementation",
	)
}

func applyEnvironmentComponentConfig(spec *yaml.Node, config apiTypes.ComponentConfig) error {
	settings := core.ComponentCapabilitySettings{}
	implementation := core.ComponentImplementationConfig{}
	var kind core.ComponentKind
	switch {
	case config.Envoy != nil:
		kind = core.ComponentKindIngressEnvoy
		settings.ZoneIDs = append([]string(nil), config.Envoy.ZoneIDs...)
		settings.Alias = config.Envoy.Alias
	case config.Caddy != nil:
		kind = core.ComponentKindIngressCaddy
		settings.ZoneIDs = append([]string(nil), config.Caddy.ZoneIDs...)
		settings.Alias = config.Caddy.Alias
		implementation.CaddyfileTemplate = config.Caddy.CaddyfileTemplate
	case config.CloudflareTunnel != nil:
		kind = core.ComponentKindEdgeCloudflare
		settings.ZoneIDs = append([]string(nil), config.CloudflareTunnel.ZoneIDs...)
		settings.SecretID = config.CloudflareTunnel.SecretID
		settings.TokenEntry = config.CloudflareTunnel.TokenEntry
		settings.PublicHostnames = core.CanonicalTunnelPublicHostnames(config.CloudflareTunnel.PublicHostnames)
		if settings.PublicHostnames == nil {
			current := yamlMappingValue(yamlMappingValue(spec, "settings"), "public_hostnames")
			if current != nil {
				if err := current.Decode(&settings.PublicHostnames); err != nil {
					return errs.Wrap(errs.KindInternal, err)
				}
			}
		}
	default:
		return errs.New(errs.KindValidationFailed, "Environment Component config is required")
	}
	if err := replaceYAMLMappingValue(spec, "implementation", scalarNode("!!str", string(kind))); err != nil {
		return err
	}
	var node yaml.Node
	if err := node.Encode(settings); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if err := replaceYAMLMappingValue(spec, "settings", &node); err != nil {
		return err
	}
	if implementation.CaddyfileTemplate == "" {
		removeYAMLMappingValue(spec, "implementation_config")
		return nil
	}
	var implementationNode yaml.Node
	if err := implementationNode.Encode(implementation); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	return replaceYAMLMappingValue(spec, "implementation_config", &implementationNode)
}
