package logfile

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// testClock is a clock a test moves by hand.
type testClock struct {
	mutex sync.Mutex
	now   time.Time
}

func (c *testClock) read() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *testClock) advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(duration)
}

// newTestWriter starts a Writer on a temporary directory with a test clock.
func newTestWriter(t *testing.T, args *NewWriterArgs) (*Writer, *testClock) {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 11, 27, 23, 0, 0, 0, time.UTC)}
	if args.Directory == "" {
		args.Directory = t.TempDir()
	}
	if args.Name == "" {
		args.Name = "app"
	}
	args.Now = clock.read
	writer, err := NewWriter(args)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close(context.Background()) })
	return writer, clock
}

// countWrites makes w send on the returned channel after each line it
// writes. Call it before the first Write.
func countWrites(w *Writer) <-chan struct{} {
	written := make(chan struct{}, 1000)
	w.beforeWrite = func() { written <- struct{}{} }
	return written
}

// fileNames lists the directory's file names, sorted.
func fileNames(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// readFile returns a file's text.
func readFile(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

// TestLinesAndPartialLines checks that complete lines are written as they
// come, a line in several writes is joined, and Close writes a line still
// waiting for its newline.
func TestLinesAndPartialLines(t *testing.T) {
	writer, _ := newTestWriter(t, &NewWriterArgs{})
	fmt.Fprint(writer, "first\nsec")
	fmt.Fprint(writer, "ond\nthird")
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(writer.directory, "app-2026-11-27-1.log")
	if got, want := readFile(t, path), "first\nsecond\nthird\n"; got != want {
		t.Fatalf("file = %q, want %q", got, want)
	}
	status, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := status.Mode().Perm(); mode != DefaultFileMode {
		t.Fatalf("file mode = %v, want %v", mode, DefaultFileMode)
	}
	if _, err := fmt.Fprint(writer, "after close\n"); err != nil || writer.Dropped() != 1 {
		t.Fatalf("a write after Close: error %v, dropped %d, want no error and 1", err, writer.Dropped())
	}
}

// TestLongLineIsWrittenInPieces checks that text past MaximumLineBytes
// without a newline is written in pieces, each ended with a newline.
func TestLongLineIsWrittenInPieces(t *testing.T) {
	writer, _ := newTestWriter(t, &NewWriterArgs{MaximumLineBytes: 4})
	fmt.Fprint(writer, "abcdefghij\nxy\n")
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := readFile(t, filepath.Join(writer.directory, "app-2026-11-27-1.log"))
	if want := "abcd\nefgh\nij\nxy\n"; got != want {
		t.Fatalf("file = %q, want %q", got, want)
	}
}

// TestRotation checks that a line that would pass MaximumFileBytes starts
// the day's next file, that a new UTC day starts at sequence 1, and that a
// new Writer continues the day's newest file while it has room.
func TestRotation(t *testing.T) {
	directory := t.TempDir()
	writer, clock := newTestWriter(t, &NewWriterArgs{Directory: directory, MaximumFileBytes: 10})
	written := countWrites(writer)
	fmt.Fprint(writer, "12345\n")
	fmt.Fprint(writer, "1234\n")
	<-written
	<-written
	clock.advance(2 * time.Hour)
	fmt.Fprint(writer, "next day\n")
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"app-2026-11-27-1.log", "app-2026-11-27-2.log", "app-2026-11-28-1.log"}
	if got := fileNames(t, directory); !slices.Equal(got, want) {
		t.Fatalf("files = %v, want %v", got, want)
	}
	if got := readFile(t, filepath.Join(directory, "app-2026-11-27-2.log")); got != "1234\n" {
		t.Fatalf("second file = %q", got)
	}
	again, againClock := newTestWriter(t, &NewWriterArgs{Directory: directory, MaximumFileBytes: 20})
	againClock.advance(2 * time.Hour)
	fmt.Fprint(again, "x\n")
	if err := again.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(directory, "app-2026-11-28-1.log")); got != "next day\nx\n" {
		t.Fatalf("continued file = %q, want the restart to append", got)
	}
}

// TestRetention checks removal by count and by age, which leaves the
// current file and files that are not this Writer's.
func TestRetention(t *testing.T) {
	directory := t.TempDir()
	for _, name := range []string{
		"app-2026-11-01-1.log", "app-2026-11-25-1.log", "app-2026-11-26-1.log",
		"app-2026-11-26-2.log", "other.log", "app-notes.txt",
	} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte("old\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writer, _ := newTestWriter(t, &NewWriterArgs{
		Directory:     directory,
		RetainedFiles: 3,
		RetainedAge:   7 * 24 * time.Hour,
	})
	fmt.Fprint(writer, "today\n")
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"app-2026-11-26-1.log", "app-2026-11-26-2.log", "app-2026-11-27-1.log",
		"app-notes.txt", "other.log",
	}
	if got := fileNames(t, directory); !slices.Equal(got, want) {
		t.Fatalf("files = %v, want %v", got, want)
	}
}

// TestFullQueueDropsAndReports checks that Write does not block while the
// file is stuck, drops what the queue cannot hold, and reports the count.
func TestFullQueueDropsAndReports(t *testing.T) {
	directory := t.TempDir()
	unblock := make(chan struct{})
	writing := make(chan struct{}, 1)
	clock := &testClock{now: time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)}
	writer, err := NewWriter(&NewWriterArgs{
		Directory:          directory,
		Name:               "app",
		QueuedLines:        2,
		DropReportInterval: time.Hour,
		Now:                clock.read,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := true
	writer.beforeWrite = func() {
		if first {
			first = false
			writing <- struct{}{}
			<-unblock
		}
	}
	fmt.Fprint(writer, "waiting\n")
	<-writing
	started := time.Now()
	for index := range 10 {
		fmt.Fprintf(writer, "line %d\n", index)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("writes into a full queue took %s", elapsed)
	}
	if got := writer.Dropped(); got != 8 {
		t.Fatalf("Dropped() = %d, want 8", got)
	}
	close(unblock)
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(readFile(t, filepath.Join(directory, "app-2026-11-27-1.log"))), "\n")
	if len(lines) != 4 {
		t.Fatalf("lines = %q, want waiting, two queued, and the report", lines)
	}
	var report struct {
		Level   string `json:"level"`
		Dropped uint64 `json:"dropped"`
	}
	if err := json.Unmarshal([]byte(lines[3]), &report); err != nil || report.Level != "WARN" || report.Dropped != 8 {
		t.Fatalf("report = %q (%v), want a WARN line with dropped 8", lines[3], err)
	}
}

// TestConcurrentSlogWriters checks that records from many goroutines through
// one slog JSON handler arrive whole, one per line.
func TestConcurrentSlogWriters(t *testing.T) {
	writer, _ := newTestWriter(t, &NewWriterArgs{QueuedLines: 10_000})
	logger := slog.New(slog.NewJSONHandler(writer, nil))
	var group sync.WaitGroup
	for worker := range 8 {
		group.Go(func() {
			for index := range 200 {
				logger.Info("request served", "worker", worker, "index", index)
			}
		})
	}
	group.Wait()
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	content := readFile(t, filepath.Join(writer.directory, "app-2026-11-27-1.log"))
	lines := bytes.Split(bytes.TrimSpace([]byte(content)), []byte("\n"))
	if len(lines) != 1600 {
		t.Fatalf("got %d lines, want 1600", len(lines))
	}
	for _, line := range lines {
		if !jsontext.Value(line).IsValid() {
			t.Fatalf("a line is not one JSON record: %q", line)
		}
	}
}

// TestNewWriterValidates checks the required arguments.
func TestNewWriterValidates(t *testing.T) {
	if _, err := NewWriter(nil); err == nil {
		t.Error("NewWriter(nil) succeeded")
	}
	if _, err := NewWriter(&NewWriterArgs{Directory: t.TempDir(), Name: "a/b"}); err != ErrInvalidName {
		t.Errorf("a name with a separator: %v, want ErrInvalidName", err)
	}
}
