package softwareactivation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	activationrecord "github.com/AlanD20/groundplane/internal/infra/etcd/softwareactivation"
	preparationrecord "github.com/AlanD20/groundplane/internal/infra/etcd/softwarepreparation"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Review is the immutable preview of one verified preparation and its
// predecessor. Approved callers carry Revision through native Task acceptance.
type Review struct {
	Revision   string
	Selection  string
	Ref        string
	Source     string
	Controller string
	Agent      string
	Console    string
}

func (service *Service) Review(ctx context.Context, preparationTaskID string) (Review, error) {
	prepared, input, err := service.captureActivation(ctx, preparationTaskID)
	if err != nil {
		return Review{}, err
	}
	return service.reviewCaptured(prepared, input)
}

func (service *Service) reviewCaptured(
	prepared keyvalue.Versioned[preparationrecord.Record],
	input activationrecord.Input,
) (Review, error) {
	var installed consolerelease.Artifact
	if service.console != nil && prepared.Record.Progress.Result.Console != nil {
		installed, _ = service.console.Current()
	}
	encoded, err := json.Marshal(struct {
		Revision int64
		Input    activationrecord.Input
		Console  consolerelease.Artifact
	}{prepared.Revision, input, installed})
	if err != nil {
		return Review{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(encoded)
	result := prepared.Record.Progress.Result
	review := Review{
		Revision: hex.EncodeToString(digest[:]), Selection: string(prepared.Record.Source.Selection),
		Ref: prepared.Record.Source.OriginalRef, Source: prepared.Record.Source.ResolvedSHA,
	}
	if result.Controller != nil {
		review.Controller = result.Controller.BinarySHA256
	}
	if result.Agent != nil {
		review.Agent = result.Agent.Artifact.Reference
	}
	if result.Console != nil {
		review.Console = result.Console.Artifact.Release + " " + result.Console.Artifact.BundleSHA256
	}
	return review, nil
}
