# Load benchmark plan: racmem background-execution refactor (PR #1046)

Date: 2026-12-25. Status: plan. The harness is not written.
Labels: **[V]** verified here by a command or file:line. **[A]** assumed, not checked.
Paths: `S` = `/private/tmp/claude-501/s/210204445010/scratchpad`, `B` = `S/bench`. `base:` = `S/tree-base/src`, `pr:` = `S/tree-pr/src`.

## 1. Decisions

| Topic | Decision |
|---|---|
| Where | Native macOS. Docker is feasible, but as an optional second environment only (section 9) |
| Verdict | Arm 3 against arm 2 = effect of the refactor. Arm 1 = the user's baseline and context |
| Load | Open loop, seeded, one fixed rate for all arms, taken from a ramp on arm 1 |
| Phases per run | settle, warm-up, steady, event window, burst, drain |
| Background CPU | 10 worker processes, each 60% duty, fixed. Nothing regulates the total |
| Bank | One golden bank, migrated once per arm, cloned per run |
| Repeats | Smoke on arm 1, then 3 runs per arm in rotated order |
| Sweep | Needs one separate 80-minute run per arm (cannot occur earlier) |
| Profiling | Separate runs, never used for latency |

**Blocker before any valid number:** the user's own server (PID 58824, `racmem serve --restart`) used 157% CPU at the first check and about 0-2% later [V: `ps`]. The machine was 32% busy with no benchmark load [V: `B/probe/burn.py`, host CPU ticks over 8 s]. The harness must not stop that server. The user must quieten the machine.

## 2. Arms

| Arm | Package | Version reported by `/observability` or `--version` |
|---|---|---|
| 1 | nuget.org `racmem` 6.0.7 | `6.0.7+f4ca8a42...` [V] |
| 2 | local pack of ab615289 | `6.0.9001+ab615289` [V] |
| 3 | local pack of 008bc43e | `6.1.9001+008bc43e` [V] |

- All three are installed in `B/arms/a1..a3` with `--tool-path` [V]. The global tool stays at 6.0.7 [V: `dotnet tool list -g`].
- **Prerelease versions are impossible without a source change.** `Directory.Build.props` accepts only `^\d+\.\d+\.\d+$` [V]. The unique versions 6.0.9001 and 6.1.9001 replace them. Only `VERSION` in the build copies was changed.
- The packages target **`net11.0`**, not .NET 10 [V: `AiRaccoon.csproj:4`]. SDK 11.0.101 and runtime 11.0.1 are installed [V].
- A plain export does not contain the model weights or the MLX runtime. They were copied from the working copy into `B/build/{base,pr}` [V]. Pack command (about 20 s each) [V]:
  `dotnet pack src/AiRaccoon/AiRaccoon.csproj -c Release '-p:RuntimeIdentifiers="osx-arm64;linux-arm64"' -p:SourceRevisionId=<sha> -o B/feed`
- **Native libraries and models are byte-identical in all arms** (ONNX Runtime, sqlite3mc, vec0, MLX, granite model) [V: SHA-256 lists `B/hash-a1..a3.txt`]. Engine differences cannot explain a result.
- The harness refuses to start if an install hash or version string changes.

### Differences between arms that are not "the scheduler"

| Difference | Arms | Treatment |
|---|---|---|
| Index on `entries(source_file)` for file lookup (6.0.8) | 1 lacks it | Leave. This is why arm 2 exists |
| Runtime sampler writes process figures every 5 min (6.0.9) | 1 lacks it | Leave. Sample externally in all arms |
| Vacuum when no interval is set: 2 h in base (`base:.../MaintenanceJobs.cs:22`), 4 h in PR (`pr:.../BankMaintenanceConfigKeys.cs`). The constant "7 days" in base is only the fallback for a bad value [V] | 2, 3 | Equalise: `vacuum-interval 1` (day) |
| Log buffer 2,048 against 16,384 rows [V: `LogConfigKeys.cs`] | 3 differs | Main runs: as shipped, reported as a product change. One extra burst pair sets `logs.buffer-capacity.global` to 16384 in both, by SQL with the server stopped because the CLI reference lists no verb for it [A: applied at start] |
| Metrics flush limited to 5,000 rows per pass in PR [V: `pr:.../MetricsFlusher.cs:55`] | 3 differs | Leave, note in the report |
| Noise and quality retention are separate jobs in PR, part of the hourly pass in base [V] | 3 differs | Leave |

**File watching is not changed by the PR.** The only difference in `Infrastructure/Watch` is one comment in `WatchDigestExecutor.cs` [V: `diff -r`]. Digests do not run in the new lanes, so watch gains or losses can only be indirect (writer contention, embed drain). State this in the report.

## 3. Isolation

1. Every CLI call and every server start uses `--data-root <run> --port <arm port>` before the verb. Without them a `settings` verb goes to the default port 7721, where the user's live server listens.
2. Never use `--restart`. Never run the bare `racmem` command. Drive the server by HTTP `/mcp`, not by a stdio proxy: a proxy may attach to another server.
3. Ports 7911/7912/7913. Abort if a listener exists.
4. After start, assert all of these:
   - `GET /observability` returns `pid` = child PID and `version` = expected string. It returns name, version, pid and otlp, **but no data root** [V].
   - `lsof -p <pid>` shows `<run>/root/memory.db` and no path in `~/.ai-raccoon` [V: method works].
   - Repeat the check at the end of the run. A changed PID invalidates the run.
5. Known leak: the process also opens files in `~/Library/Caches/racmem`, `~/Library/HTTPStorages/racmem` and the ONNX Runtime store in `~/Library/Application Support/Microsoft` [V: `lsof`]. These are shared with the user's server. No bank data goes there [A]. A per-run `HOME` may remove the leak [A, test in the smoke run].
6. `AIRACCOON_DATA_ROOT`, `AIRACCOON_LOG_LEVEL` and `OTEL_*` from the user's shell are removed. The harness sets its own values.
7. Stop with SIGTERM and wait for exit code 0 [V]. Then verify that the port is free.

## 4. Configuration (identical in all arms)

Timers read their interval at start and again only after a tick, so: configure, stop, then start for the run.

```
R="B/arms/aN/racmem --data-root <root> --port <port>"
$R project id register <guid> --name <name>
$R settings security scope add <guid> <corpus>      # realpath
$R settings watch enable '*' true                   # off by default, add_watch refuses without it
$R settings model device gpu
$R model embedding set local
$R model code set default
$R settings maintenance store vacuum-interval 1
$R settings maintenance store interval 5            # WAL checkpoint, minutes
$R settings maintenance memory enable true          # extraction is off by default
$R settings maintenance memory interval 5
$R settings maintenance sweep interval-hours 1
$R settings security access set <guid> full         # sweep skips other projects
```

- The first seven verbs work in arms 1-3 [V: smoke]. The provider is WebGPU in all three arms with `gpu` [V: "Embedding session created ... execution provider WebGPU" in each `serve.log`]. The harness asserts that line in each run, because a fallback to CPU would change the test.
- `gpu` is pinned because `auto` may resolve differently later. With WebGPU the background CPU load slows embedding only partly. A shorter CPU-engine pair (`device cpu`) is a useful sensitivity check.
- The remaining maintenance verbs exist [V: `cli-reference.md`]. Extraction and checkpoint intervals of 1 minute took effect in all arms when written to the `settings` table with the server stopped [V].

### Making background work occur inside the run

| Work | Method | Evidence |
|---|---|---|
| Vacuum | Server stopped: `UPDATE maintenance_jobs SET last_run_at = start - 86400 + offset WHERE name='vacuum'` | [V] Ran in all arms 46 s after start, for an offset of 45 s |
| WAL checkpoint | Interval 5 min | [V] with 1 min: 3 / 3 / 4 checkpoints in about 100 s |
| Extraction | Enable, interval 5 min, seed promotable notes | [V] pass ran in all arms with 1 min. Promotions were 0 because nothing was seeded |
| Sweep on demand | `trigger_maintenance` memory_cleanup, `dryRun=false` | Runs on the request path in the PR too [V: `pr:.../MaintenanceTools.cs:121-127`]. It loads the writer but **does not test the scheduler** |
| Scheduled sweep | 80-minute run, seeded low-rated old entries | Interval is clamped to at least 1 h [V: `SweepConfigKeys.cs`] and base has no start pass [V: `SweepHostedService.cs`] |

## 5. Data

- **Golden bank.** Build once with arm 1. Open a copy once in each arm, wait until no job is due and no row is pending, stop cleanly, and keep one golden root per arm. All arms report schema version 25 [V], but only 6.0.8+ has the new index.
- Clone with `cp -c` (instant on APFS) for each run. 86 GB are free [V].
- Measured on arm 1 with a noisy machine and no added load [V: `B/probe/watch64.py`, `B/probe/w64.log`]: 64 of 64 watches accepted in 15.5 s. 1,984 small files (1,024 md, 960 cs) were stored and embedded in 106-136 s, so about 15-19 files/s. The bank reached 60 MB. The server used 842 CPU seconds in roughly 200 s, about 4 cores, although the engine was WebGPU.
- Extrapolated: 20,000 files give about 600 MB in 20-25 min [A: linear].
- Size target: 500 MB to 1 GB [A]. A small bank makes vacuum meaningless: 39-57 ms on the 8 MB probe bank [V]. The code comment gives 0.6 s for 183 MB [V: `MaintenanceJobs.cs`]. The problem definition names banks of 1-3 GB. The smoke run measures the build time and fixes the size.
- **Corpus:** fixed absolute path outside the repository, restored from a clone before each run, because the bank stores absolute paths. Generated by seed. Marker tokens must stand alone as words: in the 64-watch probe 27 of 200 marker queries found nothing, but every marker was in the bank [V: SQL], and the code markers were inside longer identifiers. So check completeness by SQL, not by search.
- 8 projects, 64 watches (8 non-overlapping folders each), about 20,000 files: 35% md, 45% cs/ts/py, 10% json/yaml/txt, 10% unsupported or binary. The last group must be reported as skipped, not embedded.

## 6. Load

A schedule file (JSONL: time offset, operation, arguments) is generated from a seed before the run. All arms replay the same file. Latency starts at the **scheduled** time, not the send time.

| Stream | Steady start value [A] | Burst |
|---|---|---|
| `query` (scopes all/project/shared, memory and code text) | 40/s | same |
| `add_memory` / `update_memory` / `delete_memory` | 5/s (70/20/10%) | same |
| File edits, creates, deletes, renames | 3/s over all watches | 1,000 files in 10 s ("branch switch") |
| `get_statistics`, `get_watch_status` | 0.2/s | same |
| `ingest` of a folder, workspace open/close | 1/min | same |

Reference only: 200 sequential queries took 4.9-6.3 s in each arm on a tiny bank, on a busy machine [V]. Do not compare arms with those values.

**Ramp:** on arm 1, with background CPU on, raise the query rate and then the edit rate. Capacity is the point where p99 exceeds 1 s, errors exceed 0.5%, or pending rows (`embed_state = 'pending'` in `entries` and `code_entries`) keep growing for 2 min. The steady rates are 60% of that point. The file rates above are low because the server embeds only about 15-19 files/s without background load. Size the burst so that arm 1 drains in about 4 min, half the limit. Freeze all values for all arms. Near saturation, latency measures queue length and hides everything else.

**Phases, fixed times from server start (about 25 min with overhead):**

| Time | Phase | Content |
|---|---|---|
| 0-2 min | Settle | No load. At the end assert: no pending rows, no due job, no model migration. Otherwise the run is invalid. The length never changes |
| 2-5 min | Warm-up | Background CPU and load on. Discarded |
| 5-15 min | Steady | Extraction and checkpoint occur twice (interval 5 min) |
| 15-18 min | Event window | Same load. Vacuum forced: ledger offset 15 min 30 s from server start |
| 18-20 min | Burst | File burst. Queries and writes continue |
| 20-28 min at most | Drain | No file changes, low query rate, until no row is pending |

- Steady latency is reported with and without the seconds in which a checkpoint, extraction or other job ran (from the server log).
- A run that reaches the drain limit is valid and is recorded as "more than 8 min".
- **Telemetry settings, the same in every measured run:** `--log-level information` (the provider line and checkpoint event 510 are Information), OTLP on, one receiver per run. This adds log writes to the disk figure equally per request.

The generator is Python (stdlib asyncio). Every request logs scheduled time, send time and end time. If p99 slip exceeds 10 ms the run is invalid. An arm that uses more CPU can starve the generator and lose more runs this way, so report slip and the number of invalid runs per arm. If an arm repeatedly fails, lower the load for all arms. k6 is not installed [V].

### Background CPU

| Load | Machine busy (32% busy before load) [V] |
|---|---|
| 10 workers at 50% duty | 73% |
| 10 workers at 60% duty | 80% |
| 6 workers at 100% duty | 83% |

- Use 10 workers with a 100 ms period. Six full spinners would occupy the 4 performance cores and leave a different machine. macOS offers no CPU pinning, so equal pressure on all cores is easier to repeat.
- Calibrate on the quiet machine: choose the duty that gives 60% +/- 3 busy with no server running. Freeze it.
- Record for each run the CPU seconds the workers really received. The worker total will fall when the server competes. That is expected and must be reported, not corrected.
- 60% background plus the server leaves about 4 cores. Overload is a possible result, not a harness error.

## 7. Measurements

### Comparable in all arms (used for the verdict)

| Metric | Source |
|---|---|
| Query and write p50/p95/p99, error rate by code | Client log |
| Edit-to-searchable, keyword | Unique token written to a file, then polled by `query`. Idle values were 0.5-1.1 s in all arms [V] |
| Edit-to-embedded | Pending rows reach zero, short read-only SQL each 2 s |
| Backlog and drain time | Same SQL, plus `get_watch_status` |
| Busy errors | Client text `bank-busy`, log event 911 [V], and `sqlite` busy text in the server log |
| Writer wait and hold | `write.replace.wait_ms`, `write.replace.held_ms` in `metrics` [V: all arms] |
| Job, drain and flush durations | `job.*`, `drain.*`, `metrics.flush.*` [V: all arms] |
| Dropped logs and metrics | `logs.dropped`, `metrics.dropped`, `metrics.abandoned` |
| CPU, RSS, physical footprint, disk bytes | `proc_pid_rusage` through ctypes each second [V]. CPU times are Mach ticks, not nanoseconds: multiply by 125/3 on this Mac [V: agrees with `getrusage`]. psutil is not installed [V] |
| GC, allocation, thread pool | OTLP `System.Runtime` meter, all arms [V] |
| Bank, WAL file size | `stat` each second |

Keep every direct SQL read short: a long reader blocks the WAL checkpoint and changes the result. After shutdown, open the bank with `file:...?immutable=1`. A plain read-only open failed [V].

### Only in some arms (explanation, never verdict)

| Data | Arms |
|---|---|
| `scheduler.<topic>.lag` (seen: embed.drain, maintenance.check, maintenance.job, model.migration, extraction) [V] | 3 |
| `dotnet.*` rows in the `metrics` table [V] | 2, 3 |
| `job.wal-checkpoint`, `job.noise-retention`, `job.promotion-and-search-quality-retention` [V] | 3 |
| Lane log events 541, 542, 544-546 [V] | 3 |
| `bank.maintenance` span | 1, 2: the full pass. 3: start checkpoint only. **Same name, different meaning** [V] |

## 8. Telemetry gate (must pass per arm, before any measured run)

How signals leave the server [V]:
- Traces and metrics: OTLP, enabled only by `OTEL_EXPORTER_OTLP_ENDPOINT`, `serve` mode only (`OtlpExport.cs`, `OtlpExportState.cs`).
- **OTLP carries no logs.** Logs come from the console and from `log_entries` in the bank (Warning and above) through `logs dump`.
- `http/protobuf` works. A small Python receiver stores raw bodies for later decoding, so no collector is needed.

Probe result, sent against received:

| Operation | Sent | Arm 1 | Arm 2 | Arm 3 |
|---|---|---|---|---|
| Failed `query` (unknown project): spans / counter | 7 | 7 / 7 | 7 / 7 | 8 / 8 |
| `add_memory`: spans / counter | 50 | 50 / 50 | 50 / 50 | 50 / 50 |
| Successful `query`: spans / counter | 200 + polls | **220 / 212** | 213 / 213 | 213 / 213 |

(The poll count was not logged, so the successful-query row proves only that spans and counters agree. The real gate must log every call.)

The two mismatches are useful:
- **Arm 1:** spans carried two `service.instance.id` values [V: `strings` on the stored bodies]. The receiver port was reused while the server of a cancelled probe was still flushing. Rule: new receiver port per run, reject any foreign `service.instance.id`.
- **Arm 3:** the eighth error was `ModelMigrationInProgressException` on the first query after engine setup [V]. Seen once in one run, so it is not a finding about the PR. Rule: do not start load until the migration job is finished.

Gate steps, each with a known count:
1. 200 queries, 50 writes, 7 invalid calls: client count = spans = counter, exactly.
2. Log path: one unreadable file (mode 000) in a watch gives event 304. A writer lock held from outside gives `bank-busy` after 5.2 s and event 911. **Both work in all arms** [V: `B/probe/gate2.py`]. An invalid call gives **no** bank log row [V], so it cannot test this path.
3. Drop path: buffer capacity 10 plus many warnings must give `logs.dropped` > 0 [A, not tried]. The metric has no row when nothing is dropped [V], so "no row" must be distinguished from "not recorded".
4. Repeat step 1 at the full benchmark rate. The span queue can drop silently under load. Set `OTEL_BSP_MAX_QUEUE_SIZE` explicitly [A: the SDK honours it here].
5. Process sampler: compare with `ps` for CPU time and RSS, within 2%.
6. Red test: stop the receiver during step 1. The gate must fail.

Set `OTEL_METRIC_EXPORT_INTERVAL` to 5000 [V: honoured]. Stop by SIGTERM so that the last batch is sent.

## 9. Docker

| Check | Result |
|---|---|
| linux-arm64 package starts in local `aspnet:11.0` image (arm64, runtime 11.0.1) | [V], arm 3 only. Arms 1 and 2 not run in Docker |
| SQLite, vec0 and ONNX load | [V] server starts, vacuum runs, embedding session created |
| Embedding provider | **CPU, 3 threads** [V], against WebGPU on the host |
| File events on the container file system | [V] `lastSync` advanced after edits. Per-file completeness not checked |
| Memory | Peak RSS 472 MB with 61 files [V]. VM has 3.9 GB, 6 CPUs [V]. Probably enough for one server and the load generator with a bank up to about 1 GB [A] |
| `/proc/<pid>/io` | [V] readable |
| Existing Docker tests in the repository | None found that run the server in a container [V: search in `tests`, `.github`, `scripts`] |

Start the native `AiRaccoon` executable. CLI verbs fail when it is started through `dotnet AiRaccoon.dll` [V].

**Recommendation: native.**
- Docker changes the embedding engine from GPU to CPU and the event source from FSEvents to inotify. Users of this Mac run neither.
- The VM shares the same physical cores, so Docker does not remove noise from the host.
- 60% of 6 virtual CPUs is not 60% of the machine.
- For Docker: exact CPU limits and full isolation from the user's files. If the machine cannot be made quiet, or a Linux result is wanted, repeat the core runs there and report them separately. Never mix the two.

## 10. Profiling (separate runs)

One 15-minute run per arm, same schedule. Latency from these runs is discarded.

- `dotnet-counters collect` and `dotnet-trace collect` 11.0.756701 attach to all arms and write data [V].
- Trace 60 s in steady, 60 s across the vacuum, 60 s in the burst: CPU samples, GC, contention, thread pool. A 5 s trace was 17 MB [V].
- macOS `sample <pid> 10` for native frames (SQLite, ONNX) [A].
- `dotnet-gcdump` is not installed [V]. Install with `--tool-path` only if RSS differs.
- Check the overhead: compare throughput and CPU with the measured runs and report it.

## 11. Schedule

| Step | Time (estimate) |
|---|---|
| Golden bank and corpus | 30-60 min [A, depends on embedding speed] |
| Gate, 3 arms | 15 min |
| CPU calibration, smoke and ramp on arm 1 | 45 min |
| 9 core runs x 25-30 min | 3 h 45 min to 4 h 30 min |
| 3 sweep runs x 80 min | 4 h |
| 3 profiling runs x 20 min | 1 h |
| Log-buffer pair | 50 min |
| **Total** | **about 11-12 h unattended. Core only: about 5.5-6.5 h** |

Order: smoke on arm 1 first, as requested. Then 1-2-3, 2-3-1, 3-1-2. Two minutes of cooling between runs. Mains power, `caffeinate`, no thermal warning (none now [V: `pmset -g therm`]).

**Preflight per run:** machine under 10% busy for 60 s, port free, hashes correct, golden checksum correct. Otherwise wait, do not run.
**Postflight per run:** PID and version unchanged, slip in limit, vacuum/checkpoint/extraction each seen in the log inside the load window, provider line = WebGPU, no foreign instance id, exit code 0. A failed check makes the run invalid. Repeat it, and keep and list the invalid run.

## 12. Criteria, fixed in advance

Compare arm 3 with arm 2, using per-run values (n = 3 each). Never pool requests as if they were independent runs.

**Rule:** a difference counts only if all three values of one arm are above, or all are below, all three values of the other arm **and** the medians differ by more than the threshold. If arm 2 alone varies by more than the threshold, the answer for that metric is "cannot tell".

| Metric | Threshold | How it could mislead |
|---|---|---|
| Query p99, steady | 15% and 10 ms | Generator slip looks like server latency. Fast errors improve p99: count errors separately and give errors infinite latency |
| Query p95 inside event windows | 20% | Few samples (about 200 for a 5 s vacuum at 40/s), so no p99. An event that never ran gives a perfect value: require the log line |
| Write p99 | 15% and 10 ms | A 5 s busy timeout hides in p99.9. Report the maximum too |
| Edit-to-searchable p95 | 20% and 250 ms | Polling adds load and rounds up. A periodic catch-up scan can hide lost events: report the maximum and the count over 10 s |
| Burst drain time | 20% | Lost files drain fastest. Valid only if the completeness check passes |
| CPU seconds, bytes written | 15% | Less CPU may mean deferred work: read together with the final backlog |

**Hard failures, one occurrence is enough to investigate:**
- Final bank does not match the corpus, checked by SQL: every live file's last token is stored, no deleted file is stored, no row is pending.
- Crash, changed PID, event 542 or 546, corrupt bank (`PRAGMA integrity_check`).

`bank-busy` rate and dropped logs use the same full-separation rule as the table, not this list.

The 80-minute sweep runs are one per arm. Their results, including RSS growth, are descriptive and give no verdict.

**Statistical limits.** With 3 against 3, complete separation happens by chance in 1 of 10 cases per metric (1 of 20 for one given direction), before the threshold is applied. With six metrics a false alarm is likely enough that any single hit needs 3 more runs of arms 2 and 3. Small effects under about 15% will not be detected. "No difference found" is not "no difference".

**Expected shape [A]:** most likely gains are in event windows and burst, where base loops can overlap. A likely loss is queue lag, because one lane runs work in sequence. A steady-phase result near zero is normal.

## 13. Harness to write

`B/harness/`, Python 3 stdlib, no repository change:
`arms.py` (install, hashes, start, identity check), `corpus.py`, `schedule.py`, `golden.py`, `load.py`, `burn.py`, `sampler.py`, `otlp.py`, `gate.py`, `run.py` (one run, pre- and postflight), `campaign.py` (order, resume), `report.py`.
One folder per run: manifest, schedule hash, client log, samples, OTLP bodies, server log, final bank.

Starting points: `B/probe/probe.py` (server start, MCP calls, OTLP decoding), `B/probe/gate2.py`, `B/probe/burn.py`. The MCP endpoint needs the bearer token from `<root>/mcp-token`, and `query` requires `sessionId` [V].

**First milestone:** gate green in three arms and red with the receiver stopped. No load work before that.

## 14. Open questions

1. Can you stop your own racmem server and close heavy applications for the campaign? Without that, native numbers are not valid.
2. Is 60% the load of the *other* programs (this plan), or the total including racmem?
3. Is an 11-12 h campaign acceptable, or core only (5.5-6.5 h, no scheduled sweep)?
4. Bank size: 500 MB to 1 GB, or closer to your real bank?
5. Is WebGPU the device you use? CoreML or CPU would change the contention.

## 15. Not checked

Load at the planned rates, throughput with 60% background CPU, bank build at full size, scheduled sweep, log-drop gate, extraction with promotions, per-run `HOME`, arms 1 and 2 in Docker, encrypted banks (out of scope), 64 watches in arms 2 and 3.
