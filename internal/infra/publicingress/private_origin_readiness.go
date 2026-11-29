package publicingress

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const privateOriginReadinessPath = "/.groundplane/private-origin/readiness"

func servePrivateOriginReadiness(response http.ResponseWriter, request *http.Request) {
	nonce, valid := privateOriginHexHeader(request.Header, PrivateOriginNonceHeader)
	if !valid || !validPrivateOriginRequest(request) || request.Method != http.MethodPost ||
		request.URL.Path != privateOriginReadinessPath || request.URL.RawQuery != "" || request.URL.ForceQuery ||
		request.ContentLength != 0 || request.Body != nil && request.Body != http.NoBody ||
		len(request.TransferEncoding) != 0 || len(request.Trailer) != 0 ||
		len(request.Header.Values("Upgrade")) != 0 || len(request.Header.Values("Expect")) != 0 ||
		len(request.Header.Values(PrivateOriginTokenHeader)) != 0 ||
		len(request.Header.Values(PrivateOriginRevisionHeader)) != 0 {
		http.NotFound(response, request)
		return
	}
	encoded := hex.EncodeToString(nonce[:])
	response.Header().Set("Content-Type", "text/plain; charset=us-ascii")
	response.Header().Set("Cache-Control", "no-store")
	response.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	_, _ = io.WriteString(response, encoded)
}

// ProbeReadiness verifies the approved mTLS relay and its neutral readiness
// handler. It does not look up a publication, reach a workload, or prove a
// Release is serving. A fresh TLS connection repeats the peer checks.
func (client *PrivateOriginClient) ProbeReadiness(ctx context.Context) error {
	if client == nil || client.transport == nil || ctx == nil {
		return errs.New(errs.KindValidationFailed, "private origin readiness requires its approved relay")
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	encoded := hex.EncodeToString(nonce[:])
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	endpoint := url.URL{Scheme: "https", Host: client.address, Path: privateOriginReadinessPath}
	request, err := http.NewRequestWithContext(probe, http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	request.Header.Set(PrivateOriginNonceHeader, encoded)
	transport := client.transport.Clone()
	transport.DisableKeepAlives, transport.DisableCompression = true, true
	defer transport.CloseIdleConnections()
	response, err := transport.RoundTrip(request)
	failed := errs.New(errs.KindStateConflict, "private origin readiness could not be verified")
	if err != nil {
		return failed
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.ContentLength != int64(len(encoded)) ||
		len(response.TransferEncoding) != 0 || len(response.Trailer) != 0 {
		return failed
	}
	echo, err := io.ReadAll(io.LimitReader(response.Body, int64(len(encoded)+1)))
	if err != nil || subtle.ConstantTimeCompare(echo, []byte(encoded)) != 1 {
		return failed
	}
	return nil
}
