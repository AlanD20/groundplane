package backingservices

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

// ManagedPostgresAdoptionArtifacts describes the two selected replacement
// workloads, with no environment materializations or execution grants.
// Primary retains the original PGDATA declaration for durable lineage. A
// dedicated adopter may use it only after proving exclusive storage custody.
type ManagedPostgresAdoptionArtifacts struct {
	Primary, Proxy *agentpb.ComposeArtifact
	Reference      workexecution.Input
	Witness        backingrecords.ManagedPostgresAdoptionArtifactWitness
}

// CompileManagedPostgresAdoptionArtifacts consumes the already-reviewed
// incumbent artifact. It keeps existing PostgreSQL settings and file mounts,
// and separates the private database workload from the consumer listener.
func CompileManagedPostgresAdoptionArtifacts(encodedPlan []byte, approved workexecution.Input,
	applied *agentpb.ComposeArtifact, volumeRoot string,
) (ManagedPostgresAdoptionArtifacts, error) {
	var zero ManagedPostgresAdoptionArtifacts
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(encodedPlan, approved, volumeRoot)
	if err != nil {
		return zero, err
	}
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	if err != nil {
		return zero, err
	}
	prior := target.Predecessor
	priorBytes, priorRef, err := executionplan.CaptureBackingInstancePredecessor(plan.Prior.ID, volumeRoot,
		executionplan.BackingInstancePredecessorCapture{Target: prior.Target, HostID: prior.HostID,
			ServingRevision: prior.ServingRevision, ConsumerNetworkID: prior.ConsumerNetworkID, Applied: applied})
	if err != nil || priorRef != plan.Prior || !bytes.Equal(priorBytes, plan.PriorBytes) {
		return zero, invalidManagedPostgresAdoptionArtifacts()
	}
	runtime, manifest, err := plan.Runtime(volumeRoot)
	if err != nil {
		return zero, err
	}
	primary, consumerName, err := compileManagedPostgresAdoptionPrimary(plan, runtime, applied, prior)
	if err != nil {
		return zero, err
	}
	proxy, err := compileManagedPostgresAdoptionProxy(plan, runtime, prior, manifest, consumerName)
	if err != nil {
		return zero, err
	}
	primaryRef, err := captureManagedPostgresAdoptionArtifact(primary)
	if err != nil {
		return zero, err
	}
	proxyRef, err := captureManagedPostgresAdoptionArtifact(proxy)
	if err != nil {
		return zero, err
	}
	witness := backingrecords.ManagedPostgresAdoptionArtifactWitness{Primary: primaryRef, Proxy: proxyRef}
	reference, err := witness.Reference(approved)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresAdoptionArtifacts{Primary: primary, Proxy: proxy, Reference: reference, Witness: witness}, nil
}

func compileManagedPostgresAdoptionPrimary(
	plan executionplan.ManagedPostgresAdoptionPlan,
	runtime executionplan.ManagedPostgresAdoptionRuntime,
	applied *agentpb.ComposeArtifact,
	prior backingchange.DirectPredecessor,
) (*agentpb.ComposeArtifact, string, error) {
	baseline := applied.Services[0]
	oldSocket, err := postgres16protocol.SelectSocketVolume(applied, baseline)
	if err != nil || oldSocket == nil {
		return nil, "", invalidManagedPostgresAdoptionArtifacts()
	}
	var document yaml.Node
	if yaml.Unmarshal(applied.CanonicalYaml, &document) != nil || len(document.Content) != 1 {
		return nil, "", invalidManagedPostgresAdoptionArtifacts()
	}
	root := document.Content[0]
	services, networks, volumes := adoptionYAMLMapping(
		root,
		"services",
	), adoptionYAMLMapping(
		root,
		"networks",
	), adoptionYAMLMapping(
		root,
		"volumes",
	)
	if services == nil || networks == nil || volumes == nil || len(services.Content) != 2 ||
		len(networks.Content) != 2 ||
		adoptionYAMLValue(root, "include") != nil ||
		services.Content[0].Value != prior.Target.ComposeName {
		return nil, "", invalidManagedPostgresAdoptionArtifacts()
	}
	consumerName := networks.Content[0].Value
	upstreamName := managedBackingUpstreamName(plan.UpstreamNetworkID)
	current := services.Content[1]
	policy := adoptionYAMLMapping(current, "deploy")
	identity := adoptionYAMLValue(adoptionYAMLMapping(current, "x-gp-resource"), "id")
	if consumerName == upstreamName || !closedManagedPostgresAdoptionPrimary(current, policy) ||
		adoptionYAMLMapping(volumes, prior.Target.DataVolumeKey) == nil || identity == nil ||
		identity.Kind != yaml.ScalarNode || identity.Value != prior.Target.ServiceID {
		return nil, "", invalidManagedPostgresAdoptionArtifacts()
	}
	// Retain the incumbent PGDATA source while preventing Docker from copying
	// image contents into it. Give the platform socket a new physical identity.
	if err := sealManagedPostgresAdoptionDataMount(current, prior.Target.DataVolumeKey); err != nil {
		return nil, "", err
	}
	socket := postgres16protocol.SocketVolume{
		EnvironmentID: prior.Target.EnvironmentID,
		ServiceID:     runtime.PrimaryServiceID,
	}
	socketValue := map[string]any{"name": socket.DockerName(), "driver": "local", "labels": socket.Labels()}
	networksValue, err := managedPostgresAdoptionNetworks(plan, consumerName, false)
	if err != nil {
		return nil, "", err
	}
	primary := proto.CloneOf(applied)
	primary.ArtifactId, primary.Networks = runtime.PrimaryArtifactID, nil
	extra, err := executionplan.ManagedPostgresAdoptionAdditionalVolumes(applied, prior.Target.DataVolumeID)
	if err != nil {
		return nil, "", err
	}
	mounted := map[string]bool{prior.Target.DataVolumeKey: true, postgres16protocol.SocketVolumeComposeName: true}
	for _, mount := range extra {
		mounted[mount.Volume.GetComposeName()] = true
	}
	primary.Volumes = slices.DeleteFunc(primary.Volumes, func(volume *agentpb.ComposeVolume) bool {
		return !mounted[volume.GetComposeName()]
	})
	volumeDeclarations := volumes.Content[:0]
	for index := 0; index < len(volumes.Content); index += 2 {
		if mounted[volumes.Content[index].Value] {
			volumeDeclarations = append(volumeDeclarations, volumes.Content[index:index+2]...)
		}
	}
	volumes.Content = volumeDeclarations
	selected := primary.Services[0]
	if err := rebindManagedPostgresAdoptionService(adoptionYAMLMapping(current, "labels"), selected, plan, runtime); err != nil {
		return nil, "", err
	}
	selected.ComposeName = runtime.PrimaryName
	services.Content[0].Value = runtime.PrimaryName
	identity.Value = runtime.PrimaryServiceID
	upstreamAttachment := map[string]map[string]string{upstreamName: {"ipv4_address": plan.PrimaryUpstreamIP.String()}}
	if err := errors.Join(
		setAdoptionYAMLValue(root, "networks", networksValue),
		setAdoptionYAMLValue(volumes, postgres16protocol.SocketVolumeComposeName, socketValue),
		setAdoptionYAMLValue(current, "networks", upstreamAttachment),
		setAdoptionYAMLValue(current, "restart", "no"),
		setAdoptionYAMLValue(current, "pull_policy", "never"),
	); err != nil {
		return nil, "", err
	}
	rendered, err := yaml.Marshal(root)
	if err != nil {
		return nil, "", errs.Wrap(errs.KindInternal, err)
	}
	resealManagedPostgresAdoptionYAML(primary, rendered)
	currentSocket, err := postgres16protocol.SelectSocketVolume(primary, selected)
	if err != nil || currentSocket == nil || *currentSocket != socket ||
		executionplan.ValidateCapturedArtifact(plan.Review.ID, runtime.RenderGeneration, primary) != nil ||
		executionplan.ValidateManagedPostgresAdoptionVolumeMounts(applied, primary, prior.Target.DataVolumeID) != nil {
		return nil, "", invalidManagedPostgresAdoptionArtifacts()
	}
	return primary, consumerName, nil
}

func sealManagedPostgresAdoptionDataMount(service *yaml.Node, volumeKey string) error {
	mounts := adoptionYAMLValue(service, "volumes")
	if mounts == nil || mounts.Kind != yaml.SequenceNode {
		return invalidManagedPostgresAdoptionArtifacts()
	}
	var selected *yaml.Node
	for _, mount := range mounts.Content {
		source := adoptionYAMLValue(mount, "source")
		if source == nil || source.Value != volumeKey {
			continue
		}
		if selected != nil {
			return invalidManagedPostgresAdoptionArtifacts()
		}
		selected = mount
	}
	if selected == nil {
		return invalidManagedPostgresAdoptionArtifacts()
	}
	options := adoptionYAMLValue(selected, "volume")
	if options == nil {
		return setAdoptionYAMLValue(selected, "volume", map[string]bool{"nocopy": true})
	}
	if options.Kind != yaml.MappingNode {
		return invalidManagedPostgresAdoptionArtifacts()
	}
	return setAdoptionYAMLValue(options, "nocopy", true)
}

func closedManagedPostgresAdoptionPrimary(service, deploy *yaml.Node) bool {
	if service.Kind != yaml.MappingNode ||
		adoptionYAMLValue(service, "deploy") != deploy || adoptionYAMLValue(deploy, "restart_policy") != nil {
		return false
	}
	if replicas := adoptionYAMLValue(deploy, "replicas"); replicas != nil &&
		(replicas.Kind != yaml.ScalarNode || replicas.Tag != "!!int" || replicas.Value != "1") {
		return false
	}
	if scale := adoptionYAMLValue(service, "scale"); scale != nil &&
		(scale.Kind != yaml.ScalarNode || scale.Tag != "!!int" || scale.Value != "1") {
		return false
	}
	for _, name := range []string{"build", "container_name", "depends_on", "extends", "external_links", "ipc", "links",
		"network_mode", "pid", "ports", "profiles", "volumes_from"} {
		if adoptionYAMLValue(service, name) != nil {
			return false
		}
	}
	if privileged := adoptionYAMLValue(service, "privileged"); privileged != nil &&
		(privileged.Kind != yaml.ScalarNode || privileged.Tag != "!!bool" || privileged.Value != "false") {
		return false
	}
	if mode := adoptionYAMLValue(deploy, "mode"); mode != nil &&
		(mode.Kind != yaml.ScalarNode || mode.Value != "replicated") {
		return false
	}
	return true
}

func rebindManagedPostgresAdoptionService(labels *yaml.Node, service *agentpb.ComposeService,
	plan executionplan.ManagedPostgresAdoptionPlan, runtime executionplan.ManagedPostgresAdoptionRuntime,
) error {
	if labels == nil {
		return invalidManagedPostgresAdoptionArtifacts()
	}
	for _, pair := range service.ExpectedLabels {
		value := adoptionYAMLValue(labels, pair.Key)
		if value == nil || value.Kind != yaml.ScalarNode || value.Value != pair.Value {
			return invalidManagedPostgresAdoptionArtifacts()
		}
		switch pair.Key {
		case "com.groundplane.service-id":
			pair.Value = runtime.PrimaryServiceID
		case "com.groundplane.plan-id":
			pair.Value = plan.Review.ID
		case "com.groundplane.render-generation":
			pair.Value = strconv.FormatUint(runtime.RenderGeneration, 10)
		}
		value.Value = pair.Value
	}
	service.ServiceId = runtime.PrimaryServiceID
	return nil
}

func captureManagedPostgresAdoptionArtifact(
	artifact *agentpb.ComposeArtifact,
) (backingrecords.ManagedPostgresAdoptionArtifactReference, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	defer clear(raw)
	if err != nil {
		return backingrecords.ManagedPostgresAdoptionArtifactReference{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(raw)
	return backingrecords.ManagedPostgresAdoptionArtifactReference{
		ID:     artifact.ArtifactId,
		SHA256: hex.EncodeToString(digest[:]),
	}, nil
}

func adoptionYAMLMapping(parent *yaml.Node, key string) *yaml.Node {
	value := adoptionYAMLValue(parent, key)
	if value == nil || value.Kind != yaml.MappingNode {
		return nil
	}
	return value
}

func adoptionYAMLValue(parent *yaml.Node, key string) *yaml.Node {
	if parent == nil || parent.Kind != yaml.MappingNode {
		return nil
	}
	if index := composerender.MappingIndex(parent, key); index >= 0 {
		return parent.Content[index+1]
	}
	return nil
}

func setAdoptionYAMLValue(parent *yaml.Node, key string, value any) error {
	node := &yaml.Node{}
	if err := node.Encode(value); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if index := composerender.MappingIndex(parent, key); index >= 0 {
		parent.Content[index+1] = node
	} else {
		composerender.AppendMappingValue(parent, key, node)
	}
	return nil
}

func resealManagedPostgresAdoptionYAML(artifact *agentpb.ComposeArtifact, contents []byte) {
	digest := sha256.Sum256(contents)
	artifact.CanonicalYaml, artifact.YamlSha256 = contents, digest[:]
}

func invalidManagedPostgresAdoptionArtifacts() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption requires the exact retained runtime and isolated successor roles",
	)
}
