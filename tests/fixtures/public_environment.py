"""One private value among variables that a runner adds to say where a unit runs."""

from __future__ import annotations

RUNTIME_ENV = {"SLURM_PROCID": "0", "SLURM_NTASKS": "1", "API_KEY": "xyz"}
PUBLIC_RUNTIME_ENV = ("SLURM_PROCID", "SLURM_NTASKS")
MESSAGE = "part 10 of 1001 in /root/data/part-01.csv with xyz"
REDACTED_MESSAGE = "part 10 of 1001 in /root/data/part-01.csv with <redacted>"
