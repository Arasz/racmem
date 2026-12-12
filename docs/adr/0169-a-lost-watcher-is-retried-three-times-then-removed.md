# 0169 — A lost watcher is retried three times, then the watch is removed

Date: 2026-12-12

Status: Accepted

## Context

`WatchHostedService` marked a watch active before it started the watcher and never looked at the result. A start
that failed was logged (event 330) and never tried again, and `get_watch_status` still answered `Healthy`. A folder
deleted while the server ran left a watcher that reported nothing.

## Decision

1. Each reconcile pass checks that an active watch's path still exists. A missing path, a failed start and a
   watcher error (not a buffer overflow) all make the watcher **lost**.
2. A lost watch reports `Retrying` with the reason in `lastError`. A scan cannot turn it back to `Healthy`.
3. The start is retried 3 times, 5 minutes apart (`RecoveryInterval`). Success clears the state and queues a
   changed-files scan. A failed retry that leaves retries also queues one, because a request made while a scan runs is dropped.
4. After the third failed retry the watch registration is removed and a warning is logged (event 326):
   `Watch recovery failed after 3 attempts; watch {ProjectId} at {Path} will be removed`.

## Consequences

- Removal deletes the registration and its file fingerprints. It does not delete memory entries. Entries of files
  that are gone are deleted by the changed-files scan queued when the watcher is first lost.
- A folder that returns after about 15 minutes must be registered again with `add_watch`.
- The retry count lives in the server process. A restart starts the count again.
- A disabled project is not checked and its count is dropped.
- The retries protect the registration, not the entries: the scan queued at the first loss deletes entries of missing
  files at once.
- A single watched file that is absent during a pass is lost until the next retry, 5 minutes later.
- Removal is shared by every process on the bank. Two `serve` processes on one bank are not coordinated: a start that
  keeps failing in one of them (for example, at the OS watcher limit) removes the watch for both.
