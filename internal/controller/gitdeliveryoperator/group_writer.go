package gitdeliveryoperator

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfigureGroupAuthority forwards the native startup identity to Git delivery.
func (operator *Operator) ConfigureGroupAuthority(
	writer workexecution.Identity,
	coverage gitdelivery.GroupAuthorityCoverage,
) error {
	if operator == nil || operator.delivery == nil {
		return errs.New(errs.KindInternal, "Git Group startup authority is not composed")
	}
	return operator.delivery.ConfigureGroupAuthority(writer, coverage)
}
