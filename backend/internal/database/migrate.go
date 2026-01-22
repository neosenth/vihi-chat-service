package database

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file" // Register file source driver
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // Required for database/sql driver
)

// Migrate runs all pending migrations using golang-migrate
func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	// Find migrations directory
	migrationsDir, err := findMigrationsDir()
	if err != nil {
		return fmt.Errorf("failed to find migrations directory: %w", err)
	}

	// Get database URL from pool
	dbURL := db.Config().ConnString()

	// Open database connection using database/sql (required by golang-migrate)
	sqlDB, err := sql.Open("pgx", dbURL)
	if err != nil {
		return fmt.Errorf("failed to open database connection: %w", err)
	}
	defer sqlDB.Close()

	// Create postgres driver instance
	driver, err := postgres.WithInstance(sqlDB, &postgres.Config{})
	if err != nil {
		return fmt.Errorf("failed to create postgres driver: %w", err)
	}

	// Ensure we have an absolute path
	absMigrationsDir, err := filepath.Abs(migrationsDir)
	if err != nil {
		return fmt.Errorf("failed to resolve absolute path for migrations: %w", err)
	}
	
	// Clean the path to resolve any .. or . components
	absMigrationsDir = filepath.Clean(absMigrationsDir)
	
	// Verify the path is valid
	if absMigrationsDir == "" || absMigrationsDir == "." {
		return fmt.Errorf("invalid migrations directory path: %s", migrationsDir)
	}

	// Convert Windows paths to proper file:// URL format
	// For absolute paths on Windows, we need file:///C:/... (three slashes)
	migrationsPath := filepath.ToSlash(absMigrationsDir)

	// For Windows absolute paths, we need file:///C:/... format
	// golang-migrate expects file:// URLs with proper formatting
	var sourceURL string
	if len(migrationsPath) > 1 && migrationsPath[1] == ':' {
		// Windows absolute path (C:/Users/...)
		// Use file:/// with three slashes for Windows absolute paths
		sourceURL = fmt.Sprintf("file:///%s", migrationsPath)
	} else if len(migrationsPath) > 0 && migrationsPath[0] == '/' {
		// Unix-style absolute path (/home/...)
		sourceURL = fmt.Sprintf("file://%s", migrationsPath)
	} else {
		// Should not happen if we have absolute path, but handle it
		return fmt.Errorf("unexpected path format: %s (absolute: %s)", migrationsPath, absMigrationsDir)
	}

	// Create migrate instance using NewWithDatabaseInstance which handles file:// URLs properly
	m, err := migrate.NewWithDatabaseInstance(sourceURL, "postgres", driver)
	if err != nil {
		return fmt.Errorf("failed to create migrate instance (source: %s, path: %s): %w", sourceURL, migrationsDir, err)
	}
	defer m.Close()

	// Run migrations
	if err := m.Up(); err != nil {
		if err == migrate.ErrNoChange {
			fmt.Println("✅ Database is up to date, no migrations to run")
			return nil
		}
		return fmt.Errorf("failed to run migrations: %w", err)
	}

	version, dirty, err := m.Version()
	if err != nil && err != migrate.ErrNilVersion {
		return fmt.Errorf("failed to get migration version: %w", err)
	}

	if dirty {
		return fmt.Errorf("database is in a dirty state at version %d, manual intervention required", version)
	}

	fmt.Printf("✅ All migrations completed successfully (version: %d)\n", version)
	return nil
}

// findMigrationsDir finds the migrations directory
func findMigrationsDir() (string, error) {
	var possiblePaths []string

	// Method 1: Get the directory of the current source file
	_, filename, _, ok := runtime.Caller(0)
	if ok {
		currentDir := filepath.Dir(filename)
		// migrate.go is in internal/database, so go up to backend/
		backendDir := filepath.Join(currentDir, "..", "..")
		backendDir, err := filepath.Abs(backendDir)
		if err == nil {
			migrationsPath := filepath.Join(backendDir, "migrations")
			possiblePaths = append(possiblePaths, migrationsPath)
		}
	}

	// Method 2: Try relative to current working directory
	if wd, err := os.Getwd(); err == nil {
		possiblePaths = append(possiblePaths,
			filepath.Join(wd, "migrations"),
			filepath.Join(wd, "backend", "migrations"),
			filepath.Join(wd, "..", "migrations"),
			filepath.Join(wd, "..", "backend", "migrations"),
		)
	}

	// Try each path and return the first valid one
	for _, path := range possiblePaths {
		absPath, err := filepath.Abs(path)
		if err != nil {
			continue
		}
		// Clean the path to resolve any .. or . components
		absPath = filepath.Clean(absPath)
		
		// Verify it's a directory and not empty
		if absPath == "" || absPath == "." {
			continue
		}
		
		info, err := os.Stat(absPath)
		if err == nil && info.IsDir() {
			// Verify it contains migration files
			entries, err := os.ReadDir(absPath)
			if err == nil && len(entries) > 0 {
				return absPath, nil
			}
		}
	}

	return "", fmt.Errorf("could not find migrations directory. Tried: %v", possiblePaths)
}
