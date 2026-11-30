package remotefetch

import (
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ParseGitReference returns the Service and request IDs from a canonical pinned
// Git build reference. Its repository segments use lowercase stable IDs.
func ParseGitReference(value string) (serviceID, requestID string, err error) {
	const prefix = imagefetch.RegistryAuthority + "/gitdelivery/"
	path, ok := strings.CutPrefix(value, prefix)
	if !ok {
		return "", "", invalidGitReference()
	}
	repository, digest, pinned := strings.Cut(path, "@")
	if !pinned || !workloadimage.LocalIDValid(digest) {
		return "", "", invalidGitReference()
	}
	service, request, scoped := strings.Cut(repository, "/")
	if !scoped {
		return "", "", invalidGitReference()
	}
	serviceID, serviceOK := gitRepositoryID(ids.KindService, service)
	requestID, requestOK := gitRepositoryID(ids.KindOperation, request)
	if !serviceOK || !requestOK {
		return "", "", invalidGitReference()
	}
	return serviceID, requestID, nil
}

// ValidateGitPlan requires the requested digest to be the resolved platform
// manifest. The Controller must prove that the fetched OCI object is a manifest.
func ValidateGitPlan(plan imagefetch.Plan) error {
	if _, _, err := ParseGitReference(plan.Requested); err != nil {
		return err
	}
	if plan.Requested != plan.Reference() {
		return errs.New(errs.KindValidationFailed, "remote Git Fetch requires an exact platform manifest, not an index")
	}
	return plan.Validate()
}

func gitRepositoryID(kind ids.Kind, segment string) (string, bool) {
	prefix := string(kind) + "_"
	body, ok := strings.CutPrefix(segment, prefix)
	if !ok || len(body) != 26 {
		return "", false
	}
	id := prefix + strings.ToUpper(body)
	return id, strings.ToLower(id) == segment && ids.Validate(kind, id) == nil
}

func invalidGitReference() error {
	return errs.New(errs.KindValidationFailed, "remote Git Fetch requires a canonical pinned build image")
}
