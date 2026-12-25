"""Every knob of the benchmark. One object, stored in each manifest, hashed for resume."""
import dataclasses
import hashlib
import json


@dataclasses.dataclass(frozen=True)
class Params:
    # The four open questions of the plan.
    bg_cpu: float = 60.0            # percent of the machine
    bg_means: str = "others"        # others = the fixed generator alone; total = whole machine including the server
    profile: str = "core"           # core | full
    bank_mb: int = 600
    device: str = "gpu"
    expected_provider: str = ""     # empty = look up from device

    arms: str = "1,2,3"             # keys of arms.json, first one builds the golden bank
    seed: int = 1047               # gives the plan order 1-2-3, 2-3-1, 3-1-2
    repeats: int = 3
    projects: int = 8
    folders: int = 8                # watches per project
    notes: int = 5000               # harness choice: 60% deletable, 40% updatable
    sweep_notes: int = 200

    # Load per second. None = take from the ramp result.
    query_rate: float | None = None
    write_rate: float = 5.0
    edit_rate: float | None = None
    burst_files: int | None = None
    stat_rate: float = 0.2
    admin_per_min: float = 1.0
    probe_every: float = 5.0
    burst_seconds: float = 10.0

    # Phase lengths in seconds.
    settle: int = 120
    warmup: int = 180
    steady: int = 600
    event: int = 180
    burst: int = 120
    drain: int = 480
    stable: int = 20                # harness choice: drained = no pending and no new row for this long
    vacuum_after: int = 30          # first VACUUM is due this long after the event window opens
    vacuum_every: int = 3600        # and again after this many seconds in a longer run
    interval_min: int = 5           # checkpoint and extraction

    # Limits.
    slip_ms: float = 10.0
    quiet_percent: float = 10.0     # enforced only with --require-quiet
    outside_tolerance: float = 10.0 # flag a run whose outside CPU is this many points of the machine off the median
    quiet_seconds: int = 60
    cooldown: int = 120
    log_buffer: int | None = None   # only the log-buffer pair sets this

    def __post_init__(self):
        if self.bg_means not in ("others", "total"):
            raise ValueError("bg_means must be 'others' or 'total'")
        if self.profile not in ("core", "full"):
            raise ValueError("profile must be 'core' or 'full'")
        if not 0 <= self.bg_cpu < 100:
            raise ValueError("bg_cpu must be in [0, 100)")

    def with_(self, **kw):
        return dataclasses.replace(self, **kw)

    def arm_list(self):
        return [int(x) for x in self.arms.split(",")]

    def dict(self):
        return dataclasses.asdict(self)

    def _hash(self, d):
        return hashlib.sha256(json.dumps(d, sort_keys=True).encode()).hexdigest()[:10]

    def campaign_hash(self):
        """Repeats and profile may grow on resume; anything else would mix different experiments."""
        d = self.dict()
        for k in ("repeats", "profile"):
            d.pop(k)
        return self._hash(d)

    def golden_key(self):
        d = {k: getattr(self, k) for k in ("bank_mb", "device", "seed", "projects", "folders", "notes", "sweep_notes")}
        return f"{self.bank_mb}mb-{self.device}-s{self.seed}-{self._hash(d)}"
