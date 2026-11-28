// Package logfile writes log lines to files without ever blocking the code
// that logs. Lines wait in a bounded queue that one goroutine appends to the
// current file; when the queue is full a line is dropped and counted, and a
// report of the dropped lines is written once there is room. Files rotate at
// a size limit and at UTC midnight, and old files are removed by count and by
// age.
//
// A Writer is an io.Writer, so any slog handler can write to it:
//
//	writer, err := logfile.NewWriter(&logfile.NewWriterArgs{Directory: "/var/log/app", Name: "app"})
//	logger := slog.New(slog.NewJSONHandler(writer, nil))
//	defer writer.Close(context.Background())
//
// Files are named <Name>-<YYYY-MM-DD>-<sequence><Extension>, such as
// app-2026-11-27-1.log, with the sequence counting the files of one UTC day.
package logfile

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults for the zero values of NewWriterArgs.
const (
	DefaultExtension          = ".log"
	DefaultMaximumFileBytes   = 64 << 20
	DefaultRetainedFiles      = 30
	DefaultQueuedLines        = 4096
	DefaultMaximumLineBytes   = 64 << 10
	DefaultDropReportInterval = time.Minute
	DefaultFileMode           = os.FileMode(0o600)
)

// dayLayout is the UTC day in file names.
const dayLayout = time.DateOnly

// ErrInvalidName reports a Name that is empty or holds a path separator.
var ErrInvalidName = errors.New("the log file name must be non-empty and hold no path separator")

// NewWriterArgs configures NewWriter. Directory and Name are required; every
// other zero value takes its default.
type NewWriterArgs struct {
	// Directory holds the log files. It is created, owner-only, if missing.
	Directory string
	// Name starts every file name.
	Name string
	// Extension ends every file name; DefaultExtension when empty.
	Extension string
	// MaximumFileBytes starts a new file before a line would take the
	// current one past it; DefaultMaximumFileBytes when zero. A line longer
	// than the limit gets a file of its own.
	MaximumFileBytes int64
	// RetainedFiles is how many files are kept, the current one included;
	// DefaultRetainedFiles when zero, and every file when negative.
	RetainedFiles int
	// RetainedAge removes files of UTC days older than this; zero keeps
	// files of every age.
	RetainedAge time.Duration
	// QueuedLines is how many lines may wait to be written; past it Write
	// drops lines. DefaultQueuedLines when zero.
	QueuedLines int
	// MaximumLineBytes is the longest text held back waiting for its
	// newline; longer text is written in pieces of this size, each ended
	// with a newline. DefaultMaximumLineBytes when zero.
	MaximumLineBytes int
	// DropReport returns the line written after lines were dropped; when
	// nil, a JSON line in the shape slog's JSON handler writes.
	DropReport func(dropped uint64, now time.Time) []byte
	// DropReportInterval is how often dropped lines are reported;
	// DefaultDropReportInterval when zero.
	DropReportInterval time.Duration
	// FileMode is the permission of new files; DefaultFileMode when zero.
	FileMode os.FileMode
	// Now is the clock for file days and reports; time.Now when nil.
	Now func() time.Time
}

// Writer appends log lines to rotating files from one goroutine. Write
// never blocks on the disk. Close writes what is queued and stops.
type Writer struct {
	directory          string
	name               string
	extension          string
	maximumFileBytes   int64
	retainedFiles      int
	retainedAge        time.Duration
	maximumLineBytes   int
	dropReport         func(dropped uint64, now time.Time) []byte
	dropReportInterval time.Duration
	fileMode           os.FileMode
	now                func() time.Time

	// lineMutex guards partial and closed, which Write and Close share.
	lineMutex sync.Mutex
	partial   []byte
	closed    bool

	queue chan []byte
	stop  chan struct{}
	done  chan struct{}
	once  sync.Once

	dropped           atomic.Uint64
	droppedUnreported atomic.Uint64
	writeErrors       atomic.Uint64

	// The writing goroutine alone uses these.
	file         *os.File
	fileDay      string
	fileSequence int
	fileBytes    int64

	// beforeWrite, when set by a test, runs before each line is written.
	beforeWrite func()
}

// NewWriter creates the directory if needed and starts the goroutine that
// writes. The first file is opened with the first line.
func NewWriter(args *NewWriterArgs) (*Writer, error) {
	if args == nil {
		args = &NewWriterArgs{}
	}
	if args.Directory == "" {
		return nil, errors.New("the log directory is required")
	}
	if args.Name == "" || strings.ContainsAny(args.Name, `/\`) {
		return nil, ErrInvalidName
	}
	if err := os.MkdirAll(args.Directory, 0o700); err != nil {
		return nil, fmt.Errorf("create log directory: %w", err)
	}
	writer := &Writer{
		directory:          args.Directory,
		name:               args.Name,
		extension:          cmp.Or(args.Extension, DefaultExtension),
		maximumFileBytes:   cmp.Or(args.MaximumFileBytes, DefaultMaximumFileBytes),
		retainedFiles:      cmp.Or(args.RetainedFiles, DefaultRetainedFiles),
		retainedAge:        args.RetainedAge,
		maximumLineBytes:   cmp.Or(args.MaximumLineBytes, DefaultMaximumLineBytes),
		dropReport:         args.DropReport,
		dropReportInterval: cmp.Or(args.DropReportInterval, DefaultDropReportInterval),
		fileMode:           cmp.Or(args.FileMode, DefaultFileMode),
		now:                args.Now,
		queue:              make(chan []byte, cmp.Or(args.QueuedLines, DefaultQueuedLines)),
		stop:               make(chan struct{}),
		done:               make(chan struct{}),
	}
	if writer.dropReport == nil {
		writer.dropReport = jsonDropReport
	}
	if writer.now == nil {
		writer.now = time.Now
	}
	go writer.run()
	return writer, nil
}

// jsonDropReport is the default DropReport.
func jsonDropReport(dropped uint64, now time.Time) []byte {
	return fmt.Appendf(nil,
		`{"time":%q,"level":"WARN","msg":"log lines dropped","dropped":%d}`+"\n",
		now.UTC().Format(time.RFC3339Nano),
		dropped,
	)
}

// Write queues every complete line in text, and holds a line without its
// newline until the rest arrives. It never blocks on the disk and never
// fails: a line the queue has no room for, or one written after Close, is
// dropped and counted.
func (w *Writer) Write(text []byte) (int, error) {
	w.lineMutex.Lock()
	defer w.lineMutex.Unlock()
	if w.closed {
		lines := bytes.Count(text, []byte{'\n'})
		if len(text) > 0 && text[len(text)-1] != '\n' {
			lines++
		}
		w.countDrop(uint64(lines))
		return len(text), nil
	}
	w.partial = append(w.partial, text...)
	waiting := w.partial
	for {
		end := bytes.IndexByte(waiting, '\n')
		switch {
		case end >= 0 && end < w.maximumLineBytes:
			w.enqueue(slices.Clone(waiting[:end+1]))
			waiting = waiting[end+1:]
			continue
		case len(waiting) >= w.maximumLineBytes:
			piece := make([]byte, w.maximumLineBytes, w.maximumLineBytes+1)
			copy(piece, waiting)
			w.enqueue(append(piece, '\n'))
			waiting = waiting[w.maximumLineBytes:]
			continue
		}
		break
	}
	w.partial = append(w.partial[:0], waiting...)
	return len(text), nil
}

// enqueue queues a line, or drops it when the queue is full.
func (w *Writer) enqueue(line []byte) {
	select {
	case w.queue <- line:
	default:
		w.countDrop(1)
	}
}

// countDrop counts dropped lines.
func (w *Writer) countDrop(lines uint64) {
	w.dropped.Add(lines)
	w.droppedUnreported.Add(lines)
}

// Dropped is how many lines were dropped since the Writer started.
func (w *Writer) Dropped() uint64 { return w.dropped.Load() }

// WriteErrors is how many times opening, writing, or removing a file
// failed. A line that could not be written is lost.
func (w *Writer) WriteErrors() uint64 { return w.writeErrors.Load() }

// Close writes the queued lines and any line still waiting for its
// newline, reports dropped lines, closes the file, and waits for that or
// for ctx. Later writes are dropped.
func (w *Writer) Close(ctx context.Context) error {
	w.once.Do(func() {
		w.lineMutex.Lock()
		w.closed = true
		if len(w.partial) > 0 {
			w.enqueue(append(slices.Clone(w.partial), '\n'))
			w.partial = nil
		}
		w.lineMutex.Unlock()
		close(w.stop)
	})
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run writes queued lines until Close, then writes what is left.
func (w *Writer) run() {
	defer close(w.done)
	defer w.closeFile()
	ticker := time.NewTicker(w.dropReportInterval)
	defer ticker.Stop()
	for {
		select {
		case line := <-w.queue:
			w.writeLine(line)
		case <-ticker.C:
			w.reportDropped()
		case <-w.stop:
			for {
				select {
				case line := <-w.queue:
					w.writeLine(line)
				default:
					w.reportDropped()
					return
				}
			}
		}
	}
}

// reportDropped writes the drop report when lines were dropped.
func (w *Writer) reportDropped() {
	dropped := w.droppedUnreported.Swap(0)
	if dropped == 0 {
		return
	}
	if !w.writeLine(w.dropReport(dropped, w.now())) {
		w.droppedUnreported.Add(dropped)
	}
}

// writeLine appends one line to the current file, rotating first when the
// day changed or the line would take the file past its limit.
func (w *Writer) writeLine(line []byte) bool {
	if w.beforeWrite != nil {
		w.beforeWrite()
	}
	if err := w.prepareFile(int64(len(line))); err != nil {
		w.writeErrors.Add(1)
		return false
	}
	written, err := w.file.Write(line)
	w.fileBytes += int64(written)
	if err != nil {
		w.writeErrors.Add(1)
		return false
	}
	return true
}

// prepareFile makes w.file the file the next line of lineBytes goes to.
func (w *Writer) prepareFile(lineBytes int64) error {
	day := w.now().UTC().Format(dayLayout)
	underLimit := w.fileBytes == 0 || w.fileBytes+lineBytes <= w.maximumFileBytes
	if w.file != nil && day == w.fileDay && underLimit {
		return nil
	}
	sequence := w.fileSequence + 1
	if day != w.fileDay {
		var err error
		sequence, err = w.continuedSequence(day, lineBytes)
		if err != nil {
			return err
		}
	}
	w.closeFile()
	path := filepath.Join(w.directory, w.fileName(day, sequence))
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, w.fileMode)
	if err != nil {
		return err
	}
	status, err := file.Stat()
	if err != nil {
		file.Close()
		return err
	}
	w.file = file
	w.fileDay = day
	w.fileSequence = sequence
	w.fileBytes = status.Size()
	w.removeOldFiles()
	return nil
}

// continuedSequence is the sequence of the file a day's first line goes to:
// the day's newest file when the line still underLimit there, as after a
// restart, and otherwise the one after it.
func (w *Writer) continuedSequence(day string, lineBytes int64) (int, error) {
	files, err := w.listFiles()
	if err != nil {
		return 0, err
	}
	newest := 0
	for _, file := range files {
		if file.day == day {
			newest = max(newest, file.sequence)
		}
	}
	if newest == 0 {
		return 1, nil
	}
	status, err := os.Stat(filepath.Join(w.directory, w.fileName(day, newest)))
	if err == nil && status.Size()+lineBytes <= w.maximumFileBytes {
		return newest, nil
	}
	return newest + 1, nil
}

// closeFile closes the current file, if any.
func (w *Writer) closeFile() {
	if w.file == nil {
		return
	}
	if err := w.file.Close(); err != nil {
		w.writeErrors.Add(1)
	}
	w.file = nil
}

// fileName is the name of a day's file of a sequence.
func (w *Writer) fileName(day string, sequence int) string {
	return w.name + "-" + day + "-" + strconv.Itoa(sequence) + w.extension
}

// logFile is a log file in the directory, by its name's day and sequence.
type logFile struct {
	name     string
	day      string
	sequence int
}

// listFiles returns this Writer's files in the directory, oldest first.
// Other files are left alone.
func (w *Writer) listFiles() ([]logFile, error) {
	entries, err := os.ReadDir(w.directory)
	if err != nil {
		return nil, err
	}
	var files []logFile
	for _, entry := range entries {
		middle, matched := strings.CutPrefix(entry.Name(), w.name+"-")
		if !matched || !entry.Type().IsRegular() {
			continue
		}
		middle, matched = strings.CutSuffix(middle, w.extension)
		if !matched || len(middle) < len(dayLayout)+2 || middle[len(dayLayout)] != '-' {
			continue
		}
		day := middle[:len(dayLayout)]
		if _, err := time.Parse(dayLayout, day); err != nil {
			continue
		}
		sequence, err := strconv.Atoi(middle[len(dayLayout)+1:])
		if err != nil || sequence < 1 {
			continue
		}
		files = append(files, logFile{name: entry.Name(), day: day, sequence: sequence})
	}
	slices.SortFunc(files, func(a logFile, b logFile) int {
		if order := strings.Compare(a.day, b.day); order != 0 {
			return order
		}
		return a.sequence - b.sequence
	})
	return files, nil
}

// removeOldFiles removes files past RetainedFiles and older than
// RetainedAge, never the current one.
func (w *Writer) removeOldFiles() {
	files, err := w.listFiles()
	if err != nil {
		w.writeErrors.Add(1)
		return
	}
	cutoff := ""
	if w.retainedAge > 0 {
		cutoff = w.now().UTC().Add(-w.retainedAge).Format(dayLayout)
	}
	current := w.fileName(w.fileDay, w.fileSequence)
	surplus := 0
	if w.retainedFiles > 0 {
		surplus = len(files) - w.retainedFiles
	}
	for index, file := range files {
		if file.name == current {
			continue
		}
		if index >= surplus && file.day >= cutoff {
			continue
		}
		if err := os.Remove(filepath.Join(w.directory, file.name)); err != nil &&
			!errors.Is(err, os.ErrNotExist) {
			w.writeErrors.Add(1)
		}
	}
}
