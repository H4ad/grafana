package migrations

import (
	"context"
	"time"

	"github.com/grafana/grafana/pkg/apiserver/rest"
	"github.com/grafana/grafana/pkg/infra/db"
	sqlstoremigrator "github.com/grafana/grafana/pkg/services/sqlstore/migrator"
	"github.com/grafana/grafana/pkg/setting"
	"github.com/grafana/grafana/pkg/storage/unified/migrations/contract"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type migrationStatusReader struct {
	sqlStore db.DB
	cfg      *setting.Cfg
	registry *MigrationRegistry
}

var _ contract.MigrationStatusReader = (*migrationStatusReader)(nil)

// ProvideMigrationStatusReader creates a MigrationStatusReader and runs a one-time
// backfill of the migration log from config. The backfill handles environments
// (e.g., Grafana Cloud) where migrations are run externally and the migration log
// is not populated by the Grafana process itself.
func ProvideMigrationStatusReader(
	sqlStore db.DB,
	cfg *setting.Cfg,
	registry *MigrationRegistry,
) contract.MigrationStatusReader {
	reader := &migrationStatusReader{
		sqlStore: sqlStore,
		cfg:      cfg,
		registry: registry,
	}

	// Ensure the migration log table exists before attempting to query or backfill it.
	// This is necessary because wire ordering does not guarantee that the migration service
	// (which also creates this table) has run before this provider executes.
	if err := ensureMigrationLogTable(context.Background(), sqlStore, cfg); err != nil {
		logger.Warn("Failed to ensure migration log table exists", "error", err)
		return reader
	}

	if err := reader.backfillFromConfig(context.Background()); err != nil {
		logger.Warn("Failed to backfill migration status from config", "error", err)
	}

	return reader
}

// GetStorageMode determines the storage mode for a resource.
//
// Resolution priority:
//  1. Config Mode1 (or Mode2/Mode3 for backward compat) → DualWrite
//     This is an explicit operational knob, primarily used in cloud to hold a resource
//     in dual-write mode for validation before promoting to unified.
//  2. Migration log entry exists → Unified (data has been synced)
//  3. Config Mode4/Mode5 → Unified (temporary fallback for cloud backfill transition)
//  4. Otherwise → Legacy
func (r *migrationStatusReader) GetStorageMode(ctx context.Context, gr schema.GroupResource) (contract.StorageMode, error) {
	// Check config for explicit DualWrite modes (Mode1, Mode2, Mode3).
	// This takes priority because it's an explicit operational decision — cloud may want
	// to hold a resource in dual-write even after data has been synced.
	configKey := gr.Resource + "." + gr.Group
	if config, found := r.cfg.UnifiedStorage[configKey]; found {
		if config.DualWriterMode >= rest.Mode1 && config.DualWriterMode <= rest.Mode3 {
			return contract.StorageModeDualWrite, nil
		}
	}

	// Check the migration log (primary source of truth for "data has been synced").
	def, ok := r.findDefinition(gr)
	if ok {
		exists, err := migrationExists(ctx, r.sqlStore, def.MigrationID)
		if err != nil {
			// If the migration log query fails (e.g., table not created yet),
			// log and fall through to the config fallback rather than failing hard.
			logger.Warn("Failed to check migration log, falling back to config", "resource", gr.String(), "error", err)
		} else if exists {
			return contract.StorageModeUnified, nil
		}
	}

	// Fallback: check config for Mode4+ (for environments where migrations are external).
	// This is temporary and will be removed once all environments backfill the migration log.
	if config, found := r.cfg.UnifiedStorage[configKey]; found {
		if config.DualWriterMode >= rest.Mode4 {
			return contract.StorageModeUnified, nil
		}
	}

	return contract.StorageModeLegacy, nil
}

// findDefinition locates the MigrationDefinition that contains the given GroupResource.
func (r *migrationStatusReader) findDefinition(gr schema.GroupResource) (MigrationDefinition, bool) {
	for _, def := range r.registry.All() {
		for _, ri := range def.Resources {
			if ri.GroupResource == gr {
				return def, true
			}
		}
	}
	return MigrationDefinition{}, false
}

// backfillFromConfig writes synthetic migration log entries for resources that are
// configured as Mode4+ but don't have a migration log entry. This handles the case
// where migrations were run by external tooling (e.g., Grafana Cloud) and the
// migration log was never populated.
//
// Note: Mode1/2/3 (DualWrite) resources are NOT backfilled — they are not fully migrated.
//
// This is idempotent: if an entry already exists, it's skipped.
func (r *migrationStatusReader) backfillFromConfig(ctx context.Context) error {
	for _, def := range r.registry.All() {
		if def.MigrationID == "" {
			continue
		}

		// Check if the migration log already has this entry.
		exists, err := migrationExists(ctx, r.sqlStore, def.MigrationID)
		if err != nil {
			logger.Warn("Failed to check migration log during backfill", "migration", def.ID, "error", err)
			continue
		}
		if exists {
			continue
		}

		// Check if ALL resources in this definition are configured as Mode4+.
		allMigrated := true
		for _, ri := range def.Resources {
			configKey := ri.Resource + "." + ri.Group
			config, found := r.cfg.UnifiedStorage[configKey]
			if !found || config.DualWriterMode < rest.Mode4 {
				allMigrated = false
				break
			}
		}

		if !allMigrated {
			continue
		}

		// Backfill: insert a synthetic migration log entry.
		err = r.sqlStore.WithDbSession(ctx, func(sess *db.Session) error {
			record := sqlstoremigrator.MigrationLog{
				MigrationID: def.MigrationID,
				SQL:         "backfilled from config (external migration)",
				Success:     true,
				Timestamp:   time.Now(),
			}
			_, err := sess.Table(migrationLogTableName).Insert(&record)
			return err
		})
		if err != nil {
			logger.Warn("Failed to backfill migration log entry", "migration", def.ID, "error", err)
			continue
		}
		logger.Info("Backfilled migration log from config", "migration", def.ID, "migrationID", def.MigrationID)
	}
	return nil
}
