"""Background CPU: 10 workers with a 100 ms period and a frozen duty. Nothing regulates it during a run."""
import multiprocessing
import os
import signal
import time

WORKERS, PERIOD, TOLERANCE = 10, .1, 3.0


def fixed_duty(percent):
    """Duty at which the workers themselves ask for `percent` of the machine, whatever else runs."""
    duty = percent / 100 * os.cpu_count() / WORKERS
    if duty > 1:
        raise ValueError(f"{WORKERS} workers cannot use {percent}% of {os.cpu_count()} cores")
    return duty


def next_duty(duty, busy, target):
    if duty <= 0 and busy > target + TOLERANCE:
        raise ValueError(f"machine is {busy:.0f}% busy without any background load, target {target:.0f}%")
    if duty >= 1 and busy < target - TOLERANCE:
        raise ValueError(f"full background load gives only {busy:.0f}%, target {target:.0f}%")
    return min(1.0, max(0.0, duty + (target - busy) / 100 * os.cpu_count() / WORKERS))


def next_start(start, now):
    """Keeps the 100 ms grid when a wake-up is a little late; never catches up after a long stall."""
    return now if now > start + 1.5 * PERIOD else start + PERIOD


def spin_end(start, now, duty):
    """Full work time from the real wake-up, but never past the period."""
    return min(now + PERIOD * duty, start + PERIOD)


def worker(duty, cpu, i, parent):
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    n, start = 0, time.perf_counter()
    while os.getppid() == parent:
        end = spin_end(start, time.perf_counter(), duty.value)
        while time.perf_counter() < end:
            pass
        n += 1
        if n % 10 == 0:
            cpu[i] = time.process_time()
        start = next_start(start, time.perf_counter())
        time.sleep(max(0, start - time.perf_counter()))


class Burner:
    def __init__(self, duty):
        ctx = multiprocessing.get_context("spawn")
        self.started = time.time()
        self.duty, self.cpu = ctx.Value("d", duty), ctx.Array("d", WORKERS)
        self.ps = [ctx.Process(target=worker, args=(self.duty, self.cpu, i, os.getpid()), daemon=True) for i in range(WORKERS)]
        for p in self.ps:
            p.start()

    def stop(self):
        """(CPU seconds received, percent of the machine)."""
        for p in self.ps:
            p.terminate()
            p.join()
        used = sum(self.cpu)
        return used, 100 * used / os.cpu_count() / max(1, time.time() - self.started)


def calibrate(target, seconds=10, tries=12):
    """Mode 'total' only: the duty that gives `target` percent machine load with everything else that runs now."""
    import sampler
    b, duty, trail = Burner(0.0), 0.0, []
    try:
        for _ in range(tries):
            time.sleep(1.5)
            busy = sampler.busy(seconds)
            trail.append([round(duty, 4), round(busy, 2)])
            if abs(busy - target) <= TOLERANCE:
                return {"duty": duty, "busy": busy, "trail": trail}
            duty = next_duty(duty, busy, target)
            b.duty.value = duty
    finally:
        b.stop()
    raise ValueError(f"calibration did not converge on {target}%: {trail}")
