package mysql84execution

import (
	"context"
	"crypto/rand"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ObserveServingPrimary authenticates to the already attested server's local
// socket using its own runtime credential. The fixed query returns only
// version and UUID when the server is accepting writes.
func (executor *Executor) ObserveServingPrimary(ctx context.Context, expected Container, uuid string) (string, error) {
	if ctx == nil || expected.StartedAt.IsZero() || !mysql84protocol.ValidInstanceUUID(uuid) {
		return "", invalidExecution("managed MySQL serving identity is invalid")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	request := mysql84protocol.Request{
		Operation: mysql84protocol.OperationServingPrimary, DeadlineUnixNano: uint64(deadline.UnixNano()),
	}
	if _, err := rand.Read(request.Nonce[:]); err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	result, err := executor.Execute(ctx, expected, request, nil, nil)
	if err != nil {
		return "", err
	}
	return servingPrimaryVersion(result.Proof, uuid)
}

func servingPrimaryVersion(raw []byte, uuid string) (string, error) {
	row, newline := strings.CutSuffix(string(raw), "\n")
	version, rest, tab := strings.Cut(row, "\t")
	if !newline || !tab || rest != uuid+"\t0\t0" || version != strings.TrimSpace(version) ||
		mysql84protocol.ValidateObservedServerVersion(version) != nil {
		return "", invalidExecution("managed MySQL serving version, identity or primary state was not confirmed")
	}
	return version, nil
}
