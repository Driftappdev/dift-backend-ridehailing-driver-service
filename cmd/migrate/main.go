package main

import (
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	_ "github.com/lib/pq"
)

func main() {
	var dsn string
	var dir string
	flag.StringVar(&dsn, "dsn", envOr("DRIVER_DB_DSN", "postgres://postgres:postgres@localhost:5432/driver_service?sslmode=disable"), "postgres dsn")
	flag.StringVar(&dir, "dir", "db/migrations", "migration directory")
	flag.Parse()

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		panic(err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		panic(err)
	}

	mustExec(db, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`)

	entries, err := os.ReadDir(dir)
	if err != nil {
		panic(err)
	}
	files := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(strings.ToLower(e.Name()), ".sql") {
			continue
		}
		files = append(files, filepath.Join(dir, e.Name()))
	}
	sort.Strings(files)

	for _, file := range files {
		version := filepath.Base(file)
		var exists int
		err := db.QueryRow(`SELECT 1 FROM schema_migrations WHERE version = $1`, version).Scan(&exists)
		if err == nil {
			fmt.Printf("skip %s (already applied)\n", version)
			continue
		}
		if err != sql.ErrNoRows {
			panic(err)
		}
		content, err := os.ReadFile(file)
		if err != nil {
			panic(err)
		}
		tx, err := db.Begin()
		if err != nil {
			panic(err)
		}
		if _, err := tx.Exec(string(content)); err != nil {
			_ = tx.Rollback()
			panic(fmt.Errorf("apply %s: %w", version, err))
		}
		if _, err := tx.Exec(`INSERT INTO schema_migrations(version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback()
			panic(err)
		}
		if err := tx.Commit(); err != nil {
			panic(err)
		}
		fmt.Printf("applied %s\n", version)
	}
	fmt.Println("migrations done")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func mustExec(db *sql.DB, q string) {
	if _, err := db.Exec(q); err != nil {
		panic(err)
	}
}
