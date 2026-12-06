# File Session Store

The `filestore` package stores one file per session in a shared directory. It
is intended for applications which run multiple instances against the same
filesystem, or which need sessions to survive a process restart without adding
an external database.

```go
store, err := filestore.New("/var/lib/myapp/sessions")
if err != nil {
    log.Fatal(err)
}
defer store.StopCleanup()

sessionManager := scs.New()
sessionManager.Store = store
```

Each commit writes the new record to a temporary file, syncs it, renames it
into place, and keeps the previous complete record. Reads use the previous
record if the current record is missing, truncated, or corrupt. Updates are
serialized with an advisory file lock, so two application instances cannot
interleave a write.

Records written by older versions are read transparently. Missing fields are
filled from the configured defaults; records which cannot be decoded are moved
to the `corrupt` subdirectory and reported as missing, so one bad ticket does
not turn into a server error for every request.

Expired records are removed every minute by default. Use
`NewWithCleanupInterval` to change the interval, or `Cleanup` to trigger a
cleanup explicitly.
