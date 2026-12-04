import argparse

from . import faults

p = argparse.ArgumentParser(prog="python -m migration_lab.injector")
p.add_argument("fault", choices=["burst", "slow-consumer", "ramp", "stale-lock", "outage",
                                 "schema-drift", "stall", "clear"])
p.add_argument("--n", type=int, help="burst: rows | slow-consumer: ms | ramp, stale-lock, "
               "outage: seconds")
a = p.parse_args()
fn, n_param = {"burst": (faults.burst, "rows"), "slow-consumer": (faults.slow_consumer, "ms"),
               "ramp": (faults.ramp, "seconds"), "stale-lock": (faults.stale_lock, "hold_s"),
               "outage": (faults.outage, "seconds"), "schema-drift": (faults.schema_drift, None),
               "stall": (faults.stall, None), "clear": (faults.clear, None)}[a.fault]
fn(**{n_param: a.n}) if (a.n and n_param) else fn()
