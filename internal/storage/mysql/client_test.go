package mysql

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestOpen_RealMySQL(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set IMAGE2_TEST_MYSQL_DSN to run (e.g. image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true)")
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestMigrateUp_RealMySQL(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set IMAGE2_TEST_MYSQL_DSN to run")
	}
	if err := MigrateUp(dsn, "../../../migrations"); err != nil {
		t.Fatalf("MigrateUp: %v", err)
	}
}
