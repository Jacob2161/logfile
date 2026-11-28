# Changelog

## v0.2.0 (2026-11-28)

- Requires Go 1.27, the newest Go release; Go 1.26 is no longer
  supported.
- CI runs staticcheck and govulncheck at the versions pinned in
  `tools/go.mod`, a module of its own that importers never see.
- CI also checks formatting, `go mod tidy -diff`, and `govulncheck`.

## v0.1.0 (2026-11-28)

- First release: `Writer`, a non-blocking log file writer with rotation by
  size and UTC day, removal by count and age, dropped-line reports, and a
  bound on line length.
