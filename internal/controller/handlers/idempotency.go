package handlers

import (
	"net/http"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const idempotencyKeyHeader = "Idempotency-Key"

func (s *Server) requestHandler() http.Handler {
	return s.dispatchRequests(http.HandlerFunc(s.serveAPIRequest))
}

func (s *Server) serveAPIRequest(w http.ResponseWriter, r *http.Request) {
	if err := s.admitHTTPMutation(r); err != nil {
		s.writeProblem(w, err)
		return
	}
	if requiresIdempotencyKey(r) && !hasValidIdempotencyKey(r.Header.Values(idempotencyKeyHeader)) {
		s.writeProblem(w, errs.New(
			errs.KindValidationFailed,
			"Idempotency-Key must occur exactly once and contain 16 to 128 characters matching [A-Za-z0-9._:-]+",
		))
		return
	}
	policy := s.policyFor(r)
	if policy.validateJSON != nil && !s.prepareJSONBody(
		w, r, productionJSONBodyLimit, policy.validateJSON,
	) {
		return
	}
	if (s.controllerTaskWake == nil && s.agentTaskWake == nil) || !mayAcceptTask(r.Method) {
		s.Mux.ServeHTTP(w, r)
		return
	}
	response := &acceptedTaskResponseWriter{ResponseWriter: w}
	s.Mux.ServeHTTP(response, r)
	if response.status == http.StatusAccepted {
		if s.controllerTaskWake != nil {
			s.controllerTaskWake()
		}
		if s.agentTaskWake != nil {
			s.agentTaskWake()
		}
	}
}

type acceptedTaskResponseWriter struct {
	http.ResponseWriter
	status int
}

func (writer *acceptedTaskResponseWriter) WriteHeader(status int) {
	if writer.status != 0 {
		return
	}
	writer.status = status
	writer.ResponseWriter.WriteHeader(status)
}

func (writer *acceptedTaskResponseWriter) Write(body []byte) (int, error) {
	if writer.status == 0 {
		writer.WriteHeader(http.StatusOK)
	}
	return writer.ResponseWriter.Write(body)
}

func mayAcceptTask(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func requiresIdempotencyKey(r *http.Request) bool {
	if r.URL.Path != "/api/v1" && !strings.HasPrefix(r.URL.Path, "/api/v1/") {
		return false
	}
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		if r.Method == http.MethodPost && isReadOnlyPostPath(r.URL.Path) {
			return false
		}
		return true
	default:
		return false
	}
}

func isReadOnlyPostPath(path string) bool {
	if remainder, found := strings.CutPrefix(path, "/api/v1/environments/"); found {
		environmentID, action, found := strings.Cut(remainder, "/")
		return found && environmentID != "" && (action == "export-key" || action == "blueprint/validate" ||
			action == "restore/preview" && ids.Validate(ids.KindEnvironment, environmentID) == nil ||
			gitGroupReviewPath(environmentID, action))
	}
	if remainder, found := strings.CutPrefix(path, "/api/v1/projects/"); found {
		projectID, action, found := strings.Cut(remainder, "/")
		return found && action == "preview/policy/review" && ids.Validate(ids.KindProject, projectID) == nil
	}
	if remainder, found := strings.CutPrefix(path, "/api/v1/backing-services/"); found {
		projectID, action, found := strings.Cut(remainder, "/")
		return found && ids.Validate(ids.KindProject, projectID) == nil &&
			(action == "restores/review" || action == "database-replacements/review" || action == "runtime-changes/review" ||
				action == "postgres-managed-adoption/review" || backingPostgresRollbackReviewAction(action))
	}
	if remainder, found := strings.CutPrefix(path, "/api/v1/remote-hosts/"); found {
		hostID, action, found := strings.Cut(remainder, "/")
		return found && action == "registration/reveal" && ids.Validate(ids.KindHost, hostID) == nil
	}
	remainder, hostPath := strings.CutPrefix(path, "/api/v1/hosts/")
	hostID, action, found := strings.Cut(remainder, "/")
	return hostPath && found && action == "public-ingress/preflight" && ids.Validate(ids.KindHost, hostID) == nil
}

func backingPostgresRollbackReviewAction(action string) bool {
	restore, ok := strings.CutPrefix(action, "restores/")
	taskID, suffix, found := strings.Cut(restore, "/")
	return ok && found && suffix == "rollback/review" && ids.Validate(ids.KindTask, taskID) == nil
}

func gitGroupReviewPath(environmentID, action string) bool {
	releaseGroup, ok := strings.CutPrefix(action, "release-groups/")
	groupID, suffix, found := strings.Cut(releaseGroup, "/")
	return ok && found && suffix == "git-runs/review" && ids.Validate(ids.KindEnvironment, environmentID) == nil &&
		ids.Validate(ids.KindReleaseGroup, groupID) == nil
}

func hasValidIdempotencyKey(values []string) bool {
	if len(values) != 1 {
		return false
	}
	value := values[0]
	if len(value) < 16 || len(value) > 128 {
		return false
	}
	for i := 0; i < len(value); i++ {
		char := value[i]
		if (char >= 'A' && char <= 'Z') ||
			(char >= 'a' && char <= 'z') ||
			(char >= '0' && char <= '9') {
			continue
		}
		switch char {
		case '.', '_', ':', '-':
			continue
		default:
			return false
		}
	}
	return true
}
