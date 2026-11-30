package remoteimages

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	maxGitBlobs         = 257
	maxGitBlobBytes     = 16 << 30
	maxGitDocumentBytes = 4 << 20
)

// GitAuthority is the fixed scope and descriptor set authorized for an exact
// Git delivery manifest. The config descriptor precedes the unique layers.
type GitAuthority struct {
	Scope            workexecution.Scope `json:"scope"`
	ServiceID        string              `json:"service_id"`
	RequestID        string              `json:"request_id"`
	ServingReleaseID string              `json:"serving_release_id"`
	ManifestSize     int64               `json:"manifest_size"`
	Blobs            []GitBlob           `json:"blobs"`
}

type GitBlob struct {
	Digest string `json:"digest"`
	Size   int64  `json:"size"`
}

func (plan Plan) Validate() error {
	if ids.Validate(ids.KindTask, plan.TaskID) != nil || !validAgentExecutor(plan.Executor) {
		return corrupt()
	}
	if plan.Git == nil {
		if remotefetch.ValidatePlan(plan.Image) == nil {
			return nil
		}
		return corrupt()
	}
	git := plan.Git
	if remotefetch.ValidateGitPlan(plan.Image) != nil ||
		!validGitTarget(plan.Image.Requested, git.Scope, git.ServiceID, git.RequestID) ||
		ids.Validate(ids.KindDeployment, git.ServingReleaseID) != nil ||
		git.ManifestSize <= 0 || git.ManifestSize > maxGitDocumentBytes ||
		!validGitBlobs(plan.Image.ConfigDigest, git.Blobs) {
		return corrupt()
	}
	return nil
}

func validGitTarget(image string, scope workexecution.Scope, serviceID, requestID string) bool {
	service, request, err := remotefetch.ParseGitReference(image)
	return err == nil && service == serviceID && request == requestID &&
		scope.TenantID != "" && scope.ProjectID != "" && scope.EnvironmentID != "" && scope.Validate() == nil
}

func validGitBlobs(configDigest string, blobs []GitBlob) bool {
	if len(blobs) == 0 || len(blobs) > maxGitBlobs || blobs[0].Digest != configDigest ||
		blobs[0].Size > maxGitDocumentBytes {
		return false
	}
	seen := make(map[string]struct{}, len(blobs))
	var total int64
	for _, blob := range blobs {
		if _, duplicate := seen[blob.Digest]; duplicate || !workloadimage.LocalIDValid(blob.Digest) ||
			blob.Size <= 0 || blob.Size > maxGitBlobBytes-total {
			return false
		}
		seen[blob.Digest] = struct{}{}
		total += blob.Size
	}
	return true
}

func validAgentExecutor(executor workexecution.Identity) bool {
	return executor.Executor == workexecution.Agent && executor.Validate() == nil
}

// GitWitness proves a particular admitted Fetch was verified on its assigned
// Host. Its seal covers the entire persisted plan, including scope and blobs.
type GitWitness struct {
	HostID           string                 `json:"host_id"`
	Image            string                 `json:"image"`
	LocalImageID     string                 `json:"local_image_id"`
	Executor         workexecution.Identity `json:"executor"`
	TaskID           string                 `json:"task_id"`
	Scope            workexecution.Scope    `json:"scope"`
	ServiceID        string                 `json:"service_id"`
	RequestID        string                 `json:"request_id"`
	ServingReleaseID string                 `json:"serving_release_id"`
	PlanSHA256       string                 `json:"plan_sha256"`
}

func (plan Plan) GitWitness(localImageID string) (GitWitness, error) {
	if plan.Git == nil || plan.Validate() != nil ||
		(localImageID != plan.Image.ConfigDigest && localImageID != plan.Image.ManifestDigest) {
		return GitWitness{}, corrupt()
	}
	document, err := recordcodec.Encode("remote-image-plan", plan)
	if err != nil {
		return GitWitness{}, err
	}
	hash := sha256.Sum256(document)
	return GitWitness{
		HostID: plan.Executor.HostID, Image: plan.Image.Requested, LocalImageID: localImageID,
		Executor: plan.Executor, TaskID: plan.TaskID, Scope: plan.Git.Scope,
		ServiceID: plan.Git.ServiceID, RequestID: plan.Git.RequestID, ServingReleaseID: plan.Git.ServingReleaseID,
		PlanSHA256: hex.EncodeToString(hash[:]),
	}, nil
}

func (witness GitWitness) MatchesPlan(plan Plan) bool {
	expected, err := plan.GitWitness(witness.LocalImageID)
	return err == nil && expected == witness
}

func (witness GitWitness) valid() bool {
	return validGitTarget(witness.Image, witness.Scope, witness.ServiceID, witness.RequestID) &&
		ids.Validate(ids.KindTask, witness.TaskID) == nil &&
		ids.Validate(
			ids.KindDeployment,
			witness.ServingReleaseID,
		) == nil && witness.Executor.HostID == witness.HostID &&
		validAgentExecutor(witness.Executor) && workloadimage.LocalIDValid(witness.LocalImageID) &&
		workloadimage.LocalIDValid("sha256:"+witness.PlanSHA256)
}

func GitWitnessKey(hostID, image string) string {
	digest := sha256.Sum256([]byte(image))
	return "/v1/remote-git-image-witnesses/" + hostID + "/" + hex.EncodeToString(digest[:])
}

func ReadGitWitness(ctx context.Context, reader hostbindings.Reader, hostID, image string,
	revision int64,
) (keyvalue.Versioned[GitWitness], error) {
	if _, _, err := remotefetch.ParseGitReference(image); err != nil || ids.Validate(ids.KindHost, hostID) != nil {
		return keyvalue.Versioned[GitWitness]{}, corrupt()
	}
	value, err := read[GitWitness](ctx, reader, GitWitnessKey(hostID, image), "remote-git-image-witness", revision)
	if err == nil && value.Revision != 0 &&
		(value.Record.HostID != hostID || value.Record.Image != image || !value.Record.valid()) {
		return keyvalue.Versioned[GitWitness]{}, corrupt()
	}
	return value, err
}

func PrepareGitWitness(witness GitWitness, prior int64) (workqueue.Change, error) {
	if !witness.valid() || prior < 0 {
		return workqueue.Change{}, corrupt()
	}
	return put(GitWitnessKey(witness.HostID, witness.Image), "remote-git-image-witness", witness, prior)
}
