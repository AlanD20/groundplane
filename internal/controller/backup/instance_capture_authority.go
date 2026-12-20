package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsecrets"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

// Reserve the canonical archive's longest path, PAX records, file padding,
// and end blocks within the age plaintext bound.
const instanceArchiveFramingHeadroom = (backupvolume.MaxPathBytes+5*backupvolume.TarBlockBytes)*
	backupobject.MaximumInstanceEntries + 2*backupvolume.TarBlockBytes

// MySQLInstanceTool selects the pinned Shell image attested on the assigned
// Agent. The image reference and local ID are independent identities.
type MySQLInstanceTool struct {
	ImageReference  string
	LocalImageID    string
	PlacementGuards []etcdstore.Condition
}

type MySQLInstanceToolSelector func(context.Context, backupplanning.BackupInstanceSourceInput) (MySQLInstanceTool, error)

// NewBackupInstanceSourceResolverWithMySQLTools reuses acknowledged runtime
// evidence and selects MySQL Shell on the assigned Agent.
func NewBackupInstanceSourceResolverWithMySQLTools(
	store etcdstore.Store, shell MySQLInstanceToolSelector,
) backupplanning.BackupInstanceSourceResolver {
	resolveService := NewBackupServiceFactResolver(store)
	return func(ctx context.Context, input backupplanning.BackupInstanceSourceInput) (backupplanning.BackupInstanceSourceEvidence, error) {
		if ids.Validate(ids.KindProject, input.ProjectID) != nil ||
			ids.Validate(ids.KindService, input.ServiceID) != nil {
			return backupplanning.BackupInstanceSourceEvidence{}, errs.New(
				errs.KindValidationFailed,
				"instance backup scope is invalid",
			)
		}
		var dataTarget string
		switch input.Adapter {
		case "postgres":
			dataTarget = "/var/lib/postgresql/data"
		case "mysql":
			dataTarget = "/var/lib/mysql"
		default:
			return backupplanning.BackupInstanceSourceEvidence{}, errs.New(
				errs.KindStrategyNotImplemented,
				"instance backup requires managed PostgreSQL 16 or MySQL 8.4",
			)
		}
		selected, err := resolveService(ctx, backupplanning.BackupServiceFactInput{
			EnvironmentID: input.EnvironmentID, ServiceID: input.ServiceID, ReadRevision: input.ReadRevision,
		})
		if err != nil {
			return backupplanning.BackupInstanceSourceEvidence{}, err
		}
		var managed backingrecords.ManagedPostgresInstallationSnapshot
		if input.Adapter == "postgres" {
			managed, err = readInstanceBackupManagedPostgres(ctx, store, input, selected)
			if err != nil {
				return backupplanning.BackupInstanceSourceEvidence{}, err
			}
		}
		workload, err := instanceBackupWorkload(input, selected, managed)
		if err != nil {
			return backupplanning.BackupInstanceSourceEvidence{}, err
		}
		volume, err := instanceBackupDataVolume(selected.Artifact, workload, dataTarget)
		if err != nil {
			return backupplanning.BackupInstanceSourceEvidence{}, err
		}
		if managed.Revision != 0 &&
			volume != "gp_vol_"+strings.ToLower(managed.Installation.Topology.Primary.DataVolumeID) {
			return backupplanning.BackupInstanceSourceEvidence{}, invalidInstanceRuntime()
		}
		authority := &agentpb.BackupInstanceCaptureAuthority{
			AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
			Runtime:                proto.CloneOf(selected.Fact.Compose), DockerDataVolumeName: volume,
			Staging: &agentpb.BackupInstanceStagingAuthority{
				MaxTreeBytes:      backupformat.MaxAgeSourceBytes - instanceArchiveFramingHeadroom,
				MaxPlaintextBytes: backupformat.MaxAgeSourceBytes,
				MaxEntries:        backupobject.MaximumInstanceEntries,
			},
		}
		var guards []etcdstore.Condition
		if input.Adapter == "postgres" {
			postgres, err := readPostgresInstanceBackupAuthority(ctx, store, input, selected.Artifact, workload)
			if err != nil {
				return backupplanning.BackupInstanceSourceEvidence{}, err
			}
			if managed.Revision != 0 {
				postgres.ManagedPrimary = managed.CommandPrimary()
			}
			authority.Adapter = &agentpb.BackupInstanceCaptureAuthority_Postgres{Postgres: postgres}
		} else {
			if workload.PostgresToolsImage != "" {
				return backupplanning.BackupInstanceSourceEvidence{}, invalidInstanceRuntime()
			}
			if shell == nil {
				return backupplanning.BackupInstanceSourceEvidence{}, errs.New(errs.KindStrategyNotImplemented,
					"a pinned MySQL Shell installation is required for instance backup")
			}
			tool, err := shell(ctx, input)
			if err != nil {
				return backupplanning.BackupInstanceSourceEvidence{}, err
			}
			mysql, err := readMySQLInstanceBackupAuthority(ctx, store, tool, input, authority.Runtime)
			if err != nil {
				return backupplanning.BackupInstanceSourceEvidence{}, err
			}
			authority.Adapter = &agentpb.BackupInstanceCaptureAuthority_Mysql{Mysql: mysql}
			guards = tool.PlacementGuards
		}
		return backupplanning.BackupInstanceSourceEvidence{
			Authority:              authority,
			Fact:                   selected.Fact,
			Artifact:               selected.Artifact,
			PlacementGuards:        guards,
			ManagedPrimaryRevision: managed.Revision,
		}, nil
	}
}

func readInstanceBackupManagedPostgres(
	ctx context.Context,
	store etcdstore.Store,
	input backupplanning.BackupInstanceSourceInput,
	selected *backupplanning.BackupServiceFactEvidence,
) (backingrecords.ManagedPostgresInstallationSnapshot, error) {
	var zero backingrecords.ManagedPostgresInstallationSnapshot
	repository, err := backingrecords.NewRepository(store)
	if err != nil {
		return zero, err
	}
	owner, err := repository.ReadBackupOwner(ctx, input.ProjectID, input.ReadRevision)
	if err != nil {
		return zero, err
	}
	if owner.ProjectID != input.ProjectID || owner.EnvironmentID != input.EnvironmentID ||
		owner.ServiceID != input.ServiceID ||
		owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		owner.ReadRevision != input.ReadRevision {
		return zero, invalidInstanceRuntime()
	}
	managed, found, err := repository.FindManagedPostgresInstallation(ctx, owner)
	if err != nil || !found {
		return zero, err
	}
	if selected == nil || selected.Artifact == nil || selected.Fact == nil {
		return zero, invalidInstanceRuntime()
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(selected.Artifact)
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(encoded)
	digest := sha256.Sum256(encoded)
	topology := managed.Installation.Topology
	if selected.Artifact.GetArtifactId() != topology.PrimaryArtifactID ||
		hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 ||
		"sha256:"+hex.EncodeToString(selected.Fact.GetLocalImageIdSha256()) != topology.Primary.ImageID {
		return zero, invalidInstanceRuntime()
	}
	return managed, nil
}

func instanceBackupWorkload(
	input backupplanning.BackupInstanceSourceInput, selected *backupplanning.BackupServiceFactEvidence,
	managed backingrecords.ManagedPostgresInstallationSnapshot,
) (*agentpb.ComposeService, error) {
	if selected == nil || selected.Fact.GetServiceId() != input.ServiceID ||
		selected.Fact.GetPriorRuntimeIntent().
			GetKind() !=
			agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING ||
		selected.Artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		selected.Artifact.GetOwnerId() != input.EnvironmentID {
		return nil, invalidInstanceRuntime()
	}
	workloadID := input.ServiceID
	if managed.Revision != 0 {
		primary := managed.Installation.Topology.Primary
		if _, err := backingruntimefact.Workload(selected.Artifact, primary.ServiceID, primary.AppliedPlanID, primary.RenderGeneration); err != nil {
			return nil, err
		}
		workloadID = primary.ServiceID
	}
	var workload *agentpb.ComposeService
	for _, candidate := range selected.Artifact.Services {
		if candidate.GetServiceId() != workloadID {
			continue
		}
		if workload != nil || candidate.GetComposeName() != selected.Fact.GetCurrentName() ||
			candidate.GetExpectedReplicas() != 1 {
			return nil, invalidInstanceRuntime()
		}
		workload = candidate
	}
	project := slices.ContainsFunc(workload.GetExpectedLabels(), func(label *agentpb.LabelPair) bool {
		return label.GetKey() == "com.groundplane.project-id" && label.GetValue() == input.ProjectID
	})
	if !project {
		return nil, invalidInstanceRuntime()
	}
	return workload, nil
}

func instanceBackupDataVolume(
	artifact *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
	target string,
) (string, error) {
	sum := sha256.Sum256(artifact.GetCanonicalYaml())
	if !bytes.Equal(sum[:], artifact.GetYamlSha256()) {
		return "", invalidInstanceRuntime()
	}
	var document struct {
		Services map[string]struct {
			Volumes []struct {
				Type     string `yaml:"type"`
				Source   string `yaml:"source"`
				Target   string `yaml:"target"`
				ReadOnly bool   `yaml:"read_only"`
				Volume   struct {
					Subpath string `yaml:"subpath"`
				} `yaml:"volume"`
			} `yaml:"volumes"`
		} `yaml:"services"`
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil {
		return "", invalidInstanceRuntime()
	}
	var source string
	for _, mount := range document.Services[workload.GetComposeName()].Volumes {
		if mount.Target != target {
			continue
		}
		if source != "" || mount.Type != "volume" || mount.Source == "" || mount.ReadOnly ||
			mount.Volume.Subpath != "" {
			return "", invalidInstanceRuntime()
		}
		source = mount.Source
	}
	var volume *agentpb.ComposeVolume
	for _, candidate := range artifact.GetVolumes() {
		if source == "" || candidate.GetComposeName() != source {
			continue
		}
		if volume != nil || ids.Validate(ids.KindVolume, candidate.GetVolumeId()) != nil ||
			candidate.GetDockerName() != "gp_vol_"+strings.ToLower(candidate.GetVolumeId()) {
			return "", invalidInstanceRuntime()
		}
		volume = candidate
	}
	if volume == nil {
		return "", invalidInstanceRuntime()
	}
	return volume.GetDockerName(), nil
}

func readPostgresInstanceBackupAuthority(
	ctx context.Context, store etcdstore.Store, input backupplanning.BackupInstanceSourceInput,
	artifact *agentpb.ComposeArtifact, workload *agentpb.ComposeService,
) (*agentpb.BackupPostgresInstanceCaptureAuthority, error) {
	socket, err := postgres16protocol.SelectSocketVolume(artifact, workload)
	if err != nil {
		return nil, err
	}
	if socket == nil {
		return nil, errs.New(
			errs.KindStateConflict,
			"the acknowledged PostgreSQL runtime lacks the managed instance backup socket",
		)
	}
	key := backingpostgresrelease.Key(input.EnvironmentID, input.ServiceID)
	read, err := store.GetMany(ctx, etcdstore.GetManyRequest{Keys: []string{key}, Revision: input.ReadRevision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != input.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil ||
		read.Values[0].Key != key {
		return nil, invalidInstanceRuntime()
	}
	defer etcdstore.ClearValues(read.Values)
	release, err := backingpostgresrelease.Decode(read.Values[0].Value)
	if err != nil || release.EnvironmentID != input.EnvironmentID || release.ServiceID != input.ServiceID ||
		release.Release.Image != workload.GetPostgresToolsImage() {
		return nil, invalidInstanceRuntime()
	}
	index, err := json.Marshal(release.Release)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &agentpb.BackupPostgresInstanceCaptureAuthority{
		ManagedReleaseIndex: index, DockerSocketVolumeName: socket.DockerName(),
	}, nil
}

func readMySQLInstanceBackupAuthority(
	ctx context.Context, store etcdstore.Store, tool MySQLInstanceTool,
	input backupplanning.BackupInstanceSourceInput, runtime *agentpb.RevisionDigest,
) (*agentpb.BackupMySQLInstanceCaptureAuthority, error) {
	if !imageref.IsDigestPinned(tool.ImageReference) || !workloadimage.LocalIDValid(tool.LocalImageID) ||
		len(tool.PlacementGuards) == 0 {
		return nil, errs.New(errs.KindStateConflict, "the selected MySQL Shell installation is not pinned")
	}
	localID, err := hex.DecodeString(strings.TrimPrefix(tool.LocalImageID, "sha256:"))
	if err != nil || len(localID) != sha256.Size {
		return nil, invalidInstanceRuntime()
	}
	password, err := backupsecrets.ReadMySQLInstanceBackupPassword(
		ctx,
		store,
		input.EnvironmentID,
		input.ServiceID,
		input.ReadRevision,
		runtime,
	)
	if err != nil {
		return nil, err
	}
	defer password.Clear()
	return &agentpb.BackupMySQLInstanceCaptureAuthority{
		ToolImageReference: tool.ImageReference, ToolLocalImageIdSha256: localID, BackupAccount: "root",
		PasswordSlotId: backupsecret.MySQLInstanceBackupPasswordSlotID, PasswordSlot: password.Slot,
	}, nil
}

func invalidInstanceRuntime() error {
	return errs.New(errs.KindStateConflict, "instance backup runtime authority is unavailable or changed")
}
