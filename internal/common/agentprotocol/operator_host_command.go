package agentprotocol

import (
	"time"

	"github.com/oklog/ulid/v2"
)

const (
	OperatorHostCommandHeader       = "gp-operator-host-command"
	OperatorHostCommandVersion      = "1"
	OperatorHostCommandRequestBytes = 3_072
	OperatorHostCommandResultBytes  = 9_216
	OperatorHostCommandTimeout      = 35 * time.Second
)

func ValidOperatorHostCommandID(value string) bool {
	id, err := ulid.ParseStrict(value)
	return err == nil && value == id.String()
}
