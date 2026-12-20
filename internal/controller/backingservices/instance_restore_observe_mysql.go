package backingservices

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
)

// NewDirectMySQLRestoreObserver binds read-only predecessor evidence to the
// specific authenticated Agent selected at the planning revision.
func NewDirectMySQLRestoreObserver(
	placement *hostplacement.Resolver,
	channel directBackingGenerationChannel,
) (DirectBackingRestoreObserver, error) {
	return newDirectBackingRestoreObserver(placement, channel, backingchange.MySQL)
}
