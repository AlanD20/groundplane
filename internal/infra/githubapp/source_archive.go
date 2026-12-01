package githubapp

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const maxSourceArchiveBytes int64 = 64 << 20

// WriteSourceArchive writes the gzip-compressed source for an exact commit in
// the selected repository. The caller must discard the output on any error.
func (client *Client) WriteSourceArchive(ctx context.Context, scope Scope, commit string, destination io.Writer) error {
	if !commitPattern.MatchString(commit) || commit == "0000000000000000000000000000000000000000" ||
		destination == nil {
		return errs.New(
			errs.KindValidationFailed,
			"GitHub source requires a full commit SHA and an archive destination",
		)
	}
	access, err := client.scopedInstallation(ctx, scope, installationPermissions{Contents: "read", Metadata: "read"})
	if err != nil {
		return err
	}
	if access.repo.Archived || access.repo.Disabled {
		return errs.New(errs.KindStateConflict, "GitHub repository is archived or disabled")
	}
	redirect, err := client.request(ctx, http.MethodGet, access.path()+"/tarball/"+commit, access.token, nil)
	if err != nil {
		return err
	}
	redirect.Body.Close()
	if redirect.StatusCode != http.StatusFound {
		return responseError(redirect)
	}
	location := redirect.Header.Get("Location")
	if !validSourceArchiveLocation(location, access.repo, commit) {
		return errs.New(errs.KindStateConflict, "GitHub returned an unrecognized source archive download location")
	}
	// This URL has its own short-lived download authority. The installation
	// bearer remains on api.github.com, and the HTTP client follows no redirects.
	request, err := client.newRequest(ctx, http.MethodGet, location, nil)
	if err != nil {
		return err
	}
	request.Header.Set("Accept-Encoding", "identity")
	response, err := client.send(ctx, request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return responseError(response)
	}
	return copySourceArchive(ctx, destination, response)
}

func validSourceArchiveLocation(location string, repo Repository, commit string) bool {
	if len(location) == 0 || len(location) > 8192 {
		return false
	}
	endpoint, err := url.Parse(location)
	if err != nil || endpoint.Scheme != "https" ||
		(endpoint.Host != "codeload.github.com" && endpoint.Host != "codeload.github.com:443") ||
		endpoint.User != nil || endpoint.Opaque != "" || endpoint.Fragment != "" || endpoint.RawPath != "" {
		return false
	}
	parts := strings.Split(endpoint.Path, "/")
	return len(parts) == 5 && parts[0] == "" && strings.EqualFold(parts[1], repo.Owner) &&
		strings.EqualFold(
			parts[2],
			repo.Name,
		) && (parts[3] == "legacy.tar.gz" || parts[3] == "tar.gz") && parts[4] == commit
}

func copySourceArchive(ctx context.Context, destination io.Writer, response *http.Response) error {
	if response.ContentLength > maxSourceArchiveBytes {
		return errs.New(errs.KindValidationFailed, "GitHub source archive exceeds the download limit")
	}
	if encoding := response.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
		return errs.New(errs.KindStateConflict, "GitHub source archive uses an unexpected transfer encoding")
	}
	reader := bufio.NewReader(response.Body)
	header, err := reader.Peek(3)
	if err != nil || string(header) != "\x1f\x8b\x08" {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errs.New(errs.KindRequestUnavailable, "GitHub source archive is missing or unreadable")
	}
	count, err := io.Copy(destination, io.LimitReader(reader, maxSourceArchiveBytes))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || (response.ContentLength >= 0 && count != response.ContentLength) {
		return errs.New(errs.KindRequestUnavailable, "GitHub source archive could not be copied completely")
	}
	if count == maxSourceArchiveBytes {
		_, err := reader.ReadByte()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			return errs.New(errs.KindValidationFailed, "GitHub source archive exceeds the download limit")
		}
		if err != io.EOF {
			return errs.New(errs.KindRequestUnavailable, "GitHub source archive could not be copied completely")
		}
	}
	return nil
}
