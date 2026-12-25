# racmem load benchmark

Python 3 standard library only. Implements `../benchmark-plan.md`; the differences are listed below. Run everything from this folder.
The scratchpad can be wiped by a reboot: copy `work/campaigns/<name>` somewhere durable after a campaign.

## Commands

```
python3 -m unittest discover -s tests                 # logic tests
python3 bench.py pack <commit> --arm 4                # pack ANY commit and add it as an arm (role candidate)
python3 bench.py gate [--arm N]                       # telemetry gate, green and red part
python3 bench.py run --arm N --smoke                  # one short run
python3 bench.py run --arm N --query-rate Q --edit-rate E --burst-files B    # one full run
python3 bench.py campaign --name main [--arms 1,2,4]  # whole campaign; the same command resumes it
python3 bench.py campaign --name main --dry-run       # order and time only
python3 bench.py report --name main                   # rebuild report.md (name "single" = single runs)
```

`pack` reads the repository with `git archive`, builds in `../build/aN`, installs with `--tool-path` in `../arms/aN`, and writes `arms.json`.
It copies the untracked model weights and MLX runtime from `../build/pr`, and refuses a commit that uses another model.

`arms.json` holds name, role, folder, version and install hash. Roles: `base`, `candidate` (judged against base), `twin` (equal to base; its difference from base is the noise floor).

## Parameters (`params.py`, each one is a flag)

| Flag | Default | Meaning |
|---|---|---|
| `--bg-cpu` | 60 | Background CPU, percent of the machine |
| `--bg-means` | others | `others`: 10 workers with a fixed duty. `total`: duty found once under load of the first arm, then frozen |
| `--profile` | core | `full` adds sweep, profiling and log-buffer runs |
| `--bank-mb` | 600 | Golden bank size; files are added until it is within 5% |
| `--device` | gpu | Embedding device; the provider is asserted in every run |
| `--arms` | 1,2,3 | The first arm builds the bank and does the ramp |

Resume refuses other parameters or replaced arms. Only `--repeats` and `--profile` may change.

## Rules

- Each run: new ports, own data root, `AIRACCOON_*` and `OTEL_*` removed. PID, version, open bank file and listener are asserted at start and end; one unseen `service.instance.id` is asserted from OTLP.
- A run is invalid when client calls, spans and counter differ in any (tool, result), VACUUM, checkpoint or extraction did not run in the load window, or the generator slips over 10 ms at p99. Three invalid tries skip a step.
- A busy machine does not stop a run. Outside CPU and foreign racmem CPU are recorded each second; runs over 10 points from the median are flagged, and the verdict is repeated without them. `--require-quiet` restores the strict check.
- VACUUM is made due through the job ledger at 15:30 of each run and hourly after that. It starts at the next maintenance check, 6-13 s later in the smoke runs; `vacuum_late_s` shows this. Arms 1 and 2 sometimes ran it twice for one due time.
- Only processes the harness started are signalled, by PID.

## Slip limit on a busy machine

The plan makes a run invalid when generator slip p99 is over 10 ms (`--slip-ms`, default 10). In the last 100 MB smoke round with outside load of 29-40%,
arms 1 and 2 had 15 ms and arm 3 had 9.8 ms, so only arm 3 was valid. With the default, many runs may be lost, and not equally per arm.
Latency starts at the scheduled time, so slip adds directly to it: 15 ms is small against a p99 of seconds, but not against a p50 of 90 ms.
`--slip-ms 25` keeps such runs. This changes a criterion fixed in advance, so decide it before the campaign, not after.

## Differences from the plan

- Arm 1 is 6.2.0 and serves as A/A twin. The machine is not quiet.
- Ramp: if p99 is over 1 s already at the lowest rate, the limit moves to p95, then p50. Metrics flushes stall requests for seconds under load, so this is expected.
- Background duty is fixed at 60% per worker, not calibrated to 60% machine load, because the machine is not quiet. `background_pct` shows what the workers received.
- The settle check covers pending rows, migration and repeated digests, not due jobs. The ledger is reset to the start time instead, so none is due.
- SQLite busy text in the server log is not counted. `bank_busy` comes from client replies only.
- The load generator runs at macOS user-interactive QoS and sleeps the last 20 ms before each request in 1 ms steps. QoS alone did not keep slip under 10 ms.
- With the bigger files the top-up may need more than the planned 20,000 files to reach 600 MB.
- Harness choices the plan leaves open: 5,000 seeded notes, 20 s without a new file row = drained, ramp steps 5-160 queries/s and 0.5-16 edits/s of 150 s each, burst at most half of the corpus.
- On-demand sweep (`trigger_maintenance memory_cleanup`, plan section 4) is not part of the load.
- In every run the generator, probe and background load share the machine with the server, so slip can still make runs invalid; the report lists every invalid run with its arm and slip.
- The start values of plan section 6 (40 queries/s, 3 edits/s, 1,000-file burst) are not used: the ramp sets all three.
- The optional CPU-engine pair is not scheduled. Use `--device cpu` with its own `--name`; only the WebGPU provider string was seen in a log, so another device may need `--expected-provider`.
- Profiling overhead is not compared automatically; both figures are in the result files.
- A profiling run lasts as long as a core run, not 15 min. If an arm keeps failing on slip, lowering the load for all arms is manual (new `--name`).
- Edit-to-embedded is measured only as burst drain time. A per-run `HOME` is not used, so the cache folders named in the plan are shared.
