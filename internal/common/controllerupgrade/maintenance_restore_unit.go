package controllerupgrade

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func MaintenanceRestoreUnitName(operationID string) (string, error) {
	if ids.Validate(ids.KindOperation, operationID) != nil {
		return "", errs.New(errs.KindValidationFailed, "Controller maintenance operation is invalid")
	}
	return "groundplane-controller-maintenance-restore-" + operationID + ".service", nil
}
