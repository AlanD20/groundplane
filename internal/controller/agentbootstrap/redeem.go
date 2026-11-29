package agentbootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const redeemPath = "/api/v1/agent-bootstrap/redeem"
const maximumRedeemBody = 16 << 10

type redeemRequest struct {
	HostID string `json:"host_id"`
	CSR    string `json:"csr"`
}

func redeemHandler(cfg config.RemoteAgentBootstrapConfig, controllerCA string, redeem Redeem) http.Handler {
	active := make(chan struct{}, 16)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Cache-Control", "no-store")
		if request.URL.Path != redeemPath || request.URL.RawPath != "" || request.URL.RawQuery != "" ||
			request.URL.ForceQuery || request.URL.Opaque != "" || request.URL.IsAbs() || request.URL.Fragment != "" {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		if request.Method != http.MethodPost {
			writer.Header().Set("Allow", http.MethodPost)
			writer.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		authorization := request.Header.Values("Authorization")
		secret := ""
		if len(authorization) == 1 {
			secret, _ = strings.CutPrefix(authorization[0], "Bearer ")
		}
		if len(secret) != 43 ||
			strings.Trim(secret, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") != "" {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		default:
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		input, status := readRedeemRequest(writer, request)
		if status != http.StatusOK {
			writer.WriteHeader(status)
			return
		}
		ctx, cancel := context.WithTimeout(request.Context(), 8*time.Second)
		defer cancel()
		response, err := redeem(ctx, input.HostID, secret, input.CSR)
		if err != nil {
			writer.WriteHeader(redeemStatus(err))
			return
		}
		if !sanitizeResponse(input.HostID, &response) {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		response.ControllerEndpoint = cfg.ControllerEndpoint
		response.ControllerServerName = cfg.ControllerServerName
		response.ControllerCACertificate = controllerCA
		response.AgentImage = cfg.AgentImage
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(response)
	})
}

func readRedeemRequest(writer http.ResponseWriter, request *http.Request) (redeemRequest, int) {
	media, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(request.Header.Values("Content-Type")) != 1 {
		return redeemRequest{}, http.StatusUnsupportedMediaType
	}
	if request.ContentLength > maximumRedeemBody {
		return redeemRequest{}, http.StatusRequestEntityTooLarge
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maximumRedeemBody))
	if err != nil {
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			return redeemRequest{}, http.StatusRequestEntityTooLarge
		}
		return redeemRequest{}, http.StatusBadRequest
	}
	defer clear(raw)
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return redeemRequest{}, http.StatusBadRequest
	}
	defer clear(canonical)
	input, err := jcs.Decode[redeemRequest](canonical)
	if err != nil || ids.Validate(ids.KindHost, input.HostID) != nil || len(input.CSR) == 0 {
		return redeemRequest{}, http.StatusBadRequest
	}
	return input, http.StatusOK
}

func sanitizeResponse(hostID string, response *Response) bool {
	if response.HostID != hostID || ids.Validate(ids.KindAgent, response.AgentID) != nil || response.Generation == 0 ||
		environmentpath.ValidateRoot(response.VolumeRoot) != nil || len(response.Certificate) > maximumRedeemBody ||
		len(response.EnrollmentCACertificate) > maximumCABytes {
		return false
	}
	response.Certificate = certificateBundle([]byte(response.Certificate), false)
	response.EnrollmentCACertificate = certificateBundle([]byte(response.EnrollmentCACertificate), true)
	return response.Certificate != "" && response.EnrollmentCACertificate != ""
}

func redeemStatus(err error) int {
	kind, _ := errs.KindOf(err)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errs.IsRetryable(err) || kind == errs.KindInternal {
		return http.StatusServiceUnavailable
	}
	return http.StatusUnauthorized
}
