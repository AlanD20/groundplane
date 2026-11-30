package gitdeliveryplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GroupWriterReady wires the native lifetime callback once the composer has
// attested all required scoped writers. A startup receipt is never read back
// and adopted by a process that did not register that identity.
func (runtime *Runtime) GroupWriterReady(
	coverage gitdelivery.GroupAuthorityCoverage,
) func(context.Context, workexecution.Identity) error {
	return func(ctx context.Context, writer workexecution.Identity) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if runtime == nil || runtime.bridge == nil {
			return errs.New(errs.KindInternal, "Git Group native admission is not composed")
		}
		return runtime.Operator.ConfigureGroupAuthority(writer, coverage)
	}
}
