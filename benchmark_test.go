package logfile

import (
	"context"
	"log/slog"
	"testing"
)

// BenchmarkSlogInfo measures one slog JSON record through a Writer: the
// cost the logging goroutine pays, with the file written in the background.
func BenchmarkSlogInfo(b *testing.B) {
	writer, err := NewWriter(&NewWriterArgs{Directory: b.TempDir(), Name: "bench", QueuedLines: 1 << 16})
	if err != nil {
		b.Fatal(err)
	}
	defer writer.Close(context.Background())
	logger := slog.New(slog.NewJSONHandler(writer, nil))
	b.ReportAllocs()
	for b.Loop() {
		logger.Info("request served", "route", "/v1/orders/show", "status", 200)
	}
}
