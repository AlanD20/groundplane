package releaseoperation

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RemoteProxyImageAuthority captures Host-owned image preparation before a new
// Release exists. The enclosing graph keeps selected Host and serving pointer
// guards and independently rechecks the exact image on the selected process.
type RemoteProxyImageAuthority struct {
	reader hostbindings.Reader
	plans  *taskplanning.TaskPlanResolver
}

func NewRemoteProxyImageAuthority(reader hostbindings.Reader, plans *taskplanning.TaskPlanResolver,
) (*RemoteProxyImageAuthority, error) {
	if reader == nil || plans == nil {
		return nil, errs.New(
			errs.KindInternal,
			"remote proxy image authority needs Host evidence and the compiled catalog",
		)
	}
	return &RemoteProxyImageAuthority{reader: reader, plans: plans}, nil
}

// Capture binds one selected Service and its desired proxy slot to a durable
// native Fetch witness at the same read revision. Prior, if present, belongs to
// the currently acknowledged Release selected by the enclosing read scope.
func (source *RemoteProxyImageAuthority) Capture(ctx context.Context, selected hostplacement.Snapshot,
	projection keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection], serviceID string,
	prior *keyvalue.Versioned[releaserender.ReleaseRenderInput],
) (domain.ProxyImage, []keyvalue.Condition, error) {
	var empty domain.ProxyImage
	revision, identity := selected.ReadRevision, selected.Identity
	environmentID := projection.Record.EnvironmentID
	if ctx == nil || revision <= 0 || identity.Validate() != nil || identity.Executor != workexecution.Agent ||
		selected.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: identity.HostID}) ||
		selected.ProcessGeneration == [16]byte{} || selected.Platform.Validate() != nil ||
		selected.Platform.HostID != identity.HostID || projection.ReadRevision != revision ||
		projection.Revision <= 0 || projection.Revision > revision ||
		ids.Validate(ids.KindEnvironment, environmentID) != nil || ids.Validate(ids.KindService, serviceID) != nil {
		return empty, nil, remoteProxyImageUnavailable()
	}
	if len(projection.Record.DesiredServices) != 1 || projection.Record.DesiredServices[0].Desired.ID != serviceID ||
		projection.Record.DesiredServices[0].EnvironmentID != environmentID {
		return empty, nil, remoteProxyImageUnavailable()
	}
	implementation, err := environmentprojection.ServiceProxyImplementation(projection.Record)
	if err != nil {
		return empty, nil, err
	}
	guards := []keyvalue.Condition{
		{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: projection.Revision},
	}
	var image domain.ProxyImage
	if prior != nil {
		previous := prior.Record
		if prior.Revision <= 0 || prior.Revision > revision || prior.ReadRevision != revision ||
			ids.Validate(ids.KindDeployment, previous.ReleaseID) != nil || previous.EnvironmentID != environmentID ||
			previous.ServiceID != serviceID || previous.ProxyImage == nil || previous.ProxyImage.Validate() != nil {
			return empty, nil, remoteProxyImageUnavailable()
		}
		guards = append(guards, keyvalue.Condition{
			Key: releases.ReleaseRenderInputStagingKey("", previous.ReleaseID), ModRevision: prior.Revision,
		})
		if previous.ProxyImplementation == implementation {
			image = *previous.ProxyImage
		}
	}
	if image.Repository == "" {
		platform := selected.Platform
		image, err = source.plans.SelectServiceProxyImageForPlatform(
			implementation,
			platform.OS,
			platform.Architecture,
			platform.Variant,
		)
		if err != nil {
			return empty, nil, err
		}
	}
	actual, expected := image.Platform, selected.Platform
	if image.Validate() != nil || actual.OS != expected.OS || actual.Architecture != expected.Architecture ||
		actual.Variant != expected.Variant &&
			!(actual.Architecture == "arm64" && (actual.Variant == "" || expected.Variant == "")) {
		return empty, nil, remoteProxyImageUnavailable()
	}
	reference := image.Reference()
	canonical, err := remotefetch.Reference(reference)
	if err != nil || canonical != reference {
		return empty, nil, remoteProxyImageUnavailable()
	}
	witness, err := remoteimages.ReadWitness(ctx, source.reader, identity.HostID, reference, revision)
	if err != nil {
		return empty, nil, err
	}
	if witness.Revision == 0 {
		return empty, nil, errs.Newf(
			errs.KindStateConflict,
			"selected Host requires a successful Fetch for Service proxy image %s",
			reference,
		)
	}
	if !validRemoteProxyWitness(witness, identity, image, revision) {
		return empty, nil, remoteProxyImageUnavailable()
	}
	guards = append(
		guards,
		keyvalue.Condition{Key: remoteimages.WitnessKey(identity.HostID, reference), ModRevision: witness.Revision},
	)
	return image, guards, nil
}

func validRemoteProxyWitness(witness keyvalue.Versioned[remoteimages.Witness], executor workexecution.Identity,
	image domain.ProxyImage, revision int64,
) bool {
	return witness.Revision > 0 && witness.Revision <= revision && witness.ReadRevision == revision &&
		witness.Record.Executor.HostID == executor.HostID && witness.Record.Executor.AgentID == executor.AgentID &&
		witness.Record.Executor.Generation <= executor.Generation && image.MatchesLocalImageID(witness.Record.LocalImageID)
}

func remoteProxyImageUnavailable() error {
	return errs.New(errs.KindStateConflict, "selected Host lacks exact prepared Service proxy image evidence")
}
