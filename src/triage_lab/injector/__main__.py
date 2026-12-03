import argparse

from . import faults

p = argparse.ArgumentParser(prog="python -m triage_lab.injector")
p.add_argument("fault", choices=["burst", "slow-consumer", "ramp", "stale-lock", "outage", "clear"])
p.add_argument("--n", type=int, help="rows / ms / seconds depending on the fault")
a = p.parse_args()
fn = {"burst": faults.burst, "slow-consumer": faults.slow_consumer, "ramp": faults.ramp,
      "stale-lock": faults.stale_lock, "outage": faults.outage, "clear": faults.clear}[a.fault]
fn(a.n) if (a.n and a.fault != "clear") else fn()
