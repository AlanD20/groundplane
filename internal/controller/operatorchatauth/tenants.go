package operatorchatauth

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MaxGrantedTenants = 128

func canonicalTenantGrant(tenants []string) ([]string, error) {
	if tenants == nil {
		return nil, nil
	}
	if len(tenants) == 0 || len(tenants) > MaxGrantedTenants {
		return nil, errs.New(errs.KindValidationFailed, "Named resource access requires a bounded nonempty Tenant list")
	}
	ordered := slices.Clone(tenants)
	slices.Sort(ordered)
	for index, tenant := range ordered {
		if ids.Validate(ids.KindTenant, tenant) != nil || index > 0 && tenant == ordered[index-1] {
			return nil, errs.New(
				errs.KindValidationFailed,
				"Named resource access contains an invalid or duplicate Tenant",
			)
		}
	}
	return ordered, nil
}
