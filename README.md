# logfile

[![Go Reference](https://pkg.go.dev/badge/github.com/jacob2161/logfile.svg)](https://pkg.go.dev/github.com/jacob2161/logfile)

A non-blocking log file writer that rotates by size and UTC day and removes
old files.

```bash
go get github.com/jacob2161/logfile
```

A `Writer` is an `io.Writer`, so any `slog` handler can write to it:

```go
writer, err := logfile.NewWriter(&logfile.NewWriterArgs{
    Directory:     "/var/log/app",
    Name:          "app",
    RetainedFiles: 30,
    RetainedAge:   30 * 24 * time.Hour,
})
if err != nil {
    return err
}
defer writer.Close(context.Background())
logger := slog.New(slog.NewJSONHandler(writer, nil))
```

- **Never blocks.** Lines wait in a bounded queue that one goroutine writes.
  When the queue is full a line is dropped and counted (`Dropped`), and a
  report line says how many were dropped once there is room.
- **Rotates.** A new file starts before a line would pass
  `MaximumFileBytes` and at UTC midnight. Files are named
  `<Name>-<YYYY-MM-DD>-<sequence>.log`; a restarted program continues the
  day's newest file while it has room.
- **Removes old files.** `RetainedFiles` keeps that many files and
  `RetainedAge` removes files of older days; the current file is never
  removed, and files with other names are left alone.
- **Bounds lines.** Text without a newline waits for the rest of its line
  up to `MaximumLineBytes`, then is written in pieces.
- New files are owner-only (0600) unless `FileMode` says otherwise.

## License

MIT
