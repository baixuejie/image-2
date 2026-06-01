package main

import (
	"os"

	"github.com/baixuejie/image-2/internal/migratecmd"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
)

func main() {
	if err := migratecmd.Run(os.Args[1:], mysqlrepo.MigrateUp, os.Stdout, os.Stderr); err != nil {
		_, _ = os.Stderr.WriteString(err.Error() + "\n")
		os.Exit(1)
	}
}
