package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

const backingBackupPolicyPath = "/backing-services/{project_id}/backup-policy"

type BackingBackupPolicyService interface {
	GetBackingBackupPolicy(context.Context, string) (apiTypes.BackingBackupPolicy, error)
	SetBackingBackupPolicy(
		context.Context,
		string,
		apiTypes.BackingBackupPolicyReplacementRequest,
		string,
	) (apiTypes.BackingBackupPolicyMutationResult, error)
}

type backingBackupPolicySetInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Key       string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body      apiTypes.BackingBackupPolicyReplacementRequest
}

type backingBackupPolicyOutput struct {
	Body apiTypes.BackingBackupPolicy
}

func (s *Server) registerBackingBackupPolicies() {
	policySchema := openAPISchema[apiTypes.BackingBackupPolicy](
		s.API.OpenAPI().Components.Schemas,
		"BackingBackupPolicy",
	)
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.backup.policy.show",
		Method:      http.MethodGet,
		Path:        backingBackupPolicyPath,
		Summary:     "Show the Backing Service backup policy",
		Tags:        []string{"Backing service"},
	}, s.showBackingBackupPolicy)
	huma.Register(s.API, huma.Operation{
		OperationID:   "backing-service.backup.policy.set",
		Method:        http.MethodPut,
		Path:          backingBackupPolicyPath,
		Summary:       "Replace the Backing Service backup policy",
		Tags:          []string{"Backing service"},
		DefaultStatus: http.StatusOK,
		Responses: map[string]*huma.Response{
			"200": {
				Description: http.StatusText(http.StatusOK),
				Content:     map[string]*huma.MediaType{"application/json": {Schema: policySchema}},
			},
		},
	}, s.setBackingBackupPolicy)
	s.setRoutePolicy("PUT /api/v1"+backingBackupPolicyPath, routePolicy{
		body: jsonBody, validateJSON: validateBackingBackupPolicyReplacementJSON,
	})
}

func (s *Server) showBackingBackupPolicy(
	ctx context.Context,
	request *backingServiceShowInput,
) (*backingBackupPolicyOutput, error) {
	if s.backingBackupPolicies == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service backup policy reader is not configured")
	}
	policy, err := s.backingBackupPolicies.GetBackingBackupPolicy(ctx, request.ProjectID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &backingBackupPolicyOutput{Body: policy}, nil
}

func (s *Server) setBackingBackupPolicy(
	ctx context.Context,
	request *backingBackupPolicySetInput,
) (*backupPolicySetOutput, error) {
	if s.backingBackupPolicies == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service backup policy mutator is not configured")
	}
	result, err := s.backingBackupPolicies.SetBackingBackupPolicy(ctx, request.ProjectID, request.Body, request.Key)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return s.backupPolicyResponse(result.Representation)
}

func validateBackingBackupPolicyReplacementJSON(body []byte) error {
	var request apiTypes.BackingBackupPolicyReplacementRequest
	return json.Unmarshal(body, &request)
}
