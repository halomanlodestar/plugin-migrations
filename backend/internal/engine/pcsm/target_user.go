package pcsm

import (
	"context"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
)

// TargetUserManager creates and removes the MongoDB identity PCSM uses on a
// managed target. Implementations must never return credentials in errors.
type TargetUserManager interface {
	Provision(
		ctx context.Context,
		migrationID string,
		target engine.TargetInstance,
		connection engine.Connection,
	) (engine.Connection, error)
	Cleanup(
		ctx context.Context,
		migrationID string,
		target engine.TargetInstance,
		connection engine.Connection,
	) error
}
