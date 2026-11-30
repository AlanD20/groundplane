// Package gitpreviewbuild defines the explicitly reviewed trusted Preview build.
package gitpreviewbuild

import (
	"path"
	"regexp"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/gitselector"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Config is independent of the resource preset and the verified PR head. The
// native Git binding validates its fields, including the explicit Runner.
type Config struct {
	WorkflowID     int64  `json:"workflow_id"`
	WorkflowRef    string `json:"workflow_ref"`
	WorkflowCommit string `json:"workflow_commit"`
	Dockerfile     string `json:"dockerfile"`
	BuildContext   string `json:"build_context"`
	RunnerLabel    string `json:"runner_label"`
	RunnerGroup    string `json:"runner_group,omitempty"`
	RunnerGroupID  int64  `json:"runner_group_id,omitempty"`
}

var (
	commitPattern = regexp.MustCompile(`\A[0-9a-f]{40}\z`)
	branchPattern = regexp.MustCompile(`\A[A-Za-z0-9._/-]{1,200}\z`)
	pathPattern   = regexp.MustCompile(`\A[A-Za-z0-9._/-]{1,250}\z`)
)

func (config Config) Validate() error {
	selector := gitselector.Selector{
		Label:   config.RunnerLabel,
		Group:   config.RunnerGroup,
		GroupID: config.RunnerGroupID,
	}
	if config.WorkflowID <= 0 || !validCommit(config.WorkflowCommit) || !validBranch(config.WorkflowRef) ||
		!validPath(config.Dockerfile, false) || !validPath(config.BuildContext, true) || !selector.Valid() {
		return errs.New(
			errs.KindValidationFailed,
			"Preview requires a pinned workflow and an explicit compatible Runner",
		)
	}
	return nil
}

func validCommit(commit string) bool {
	return commitPattern.MatchString(commit) && commit != strings.Repeat("0", 40)
}

func validBranch(value string) bool {
	if !branchPattern.MatchString(value) || strings.HasPrefix(value, "-") || strings.HasSuffix(value, ".") ||
		strings.Contains(value, "..") || strings.HasPrefix(value, "refs/") {
		return false
	}
	for member := range strings.SplitSeq(value, "/") {
		if member == "" || strings.HasPrefix(member, ".") || strings.HasSuffix(member, ".lock") {
			return false
		}
	}
	return true
}

func validPath(value string, allowDot bool) bool {
	if value == "." {
		return allowDot
	}
	return pathPattern.MatchString(value) && !strings.HasPrefix(value, "/") && path.Clean(value) == value &&
		value != ".." && !strings.HasPrefix(value, "../")
}
