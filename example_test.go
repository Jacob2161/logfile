package logfile_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/jacob2161/logfile"
)

// A service logs JSON records to rotating files in its log directory.
func Example() {
	directory, err := os.MkdirTemp("", "logs")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(directory)
	writer, err := logfile.NewWriter(&logfile.NewWriterArgs{
		Directory:     directory,
		Name:          "server",
		RetainedFiles: 14,
		RetainedAge:   14 * 24 * time.Hour,
		Now:           func() time.Time { return time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		panic(err)
	}
	logger := slog.New(slog.NewJSONHandler(writer, nil))
	logger.Info("server started", "address", "127.0.0.1:8080")
	if err := writer.Close(context.Background()); err != nil {
		panic(err)
	}
	names, _ := filepath.Glob(filepath.Join(directory, "*"))
	for _, name := range names {
		fmt.Println(filepath.Base(name))
	}
	// Output: server-2026-11-27-1.log
}
