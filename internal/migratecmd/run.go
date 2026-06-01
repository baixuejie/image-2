package migratecmd

import (
	"flag"
	"fmt"
	"io"

	"github.com/baixuejie/image-2/internal/config"
)

type Migrator func(dsn, migrationsDir string) error

func Run(args []string, migrate Migrator, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "configs/config.yaml", "path to config file")
	migrationsDir := fs.String("migrations-dir", "migrations", "path to migrations directory")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if err := migrate(cfg.MySQL.DSN, *migrationsDir); err != nil {
		return fmt.Errorf("migrate up: %w", err)
	}
	_, _ = fmt.Fprintln(stdout, "migrations applied")
	return nil
}
