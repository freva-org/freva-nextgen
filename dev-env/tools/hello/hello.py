"""The example tool: reads the job input, talks, writes results."""

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

job = json.loads(Path(sys.argv[-1]).read_text())
parameters = job["parameters"]
out = Path(job["output_dir"])
files = parameters["input_files"]
print(f"{parameters['greeting']} from {job['tool']['name']} {job['tool']['version']}")
print(f"The search for {parameters['variable']} found {len(files)} files.", flush=True)
for second in range(parameters["seconds"]):
    print(f"working ... {second + 1}/{parameters['seconds']}", flush=True)
    time.sleep(1)
readable = [f for f in files if Path(f).is_file()]
if len(readable) < len(files):
    print(
        f"{len(files) - len(readable)} of them aren't readable here.", file=sys.stderr
    )

(out / "summary.txt").write_text("\n".join(files) + "\n")
# A 1x1 PNG, for a preview without a plotting library
(out / "dot.png").write_bytes(
    bytes.fromhex(
        "89504e470d0a1a0a0000000d4948445200000001000000010806000000"
        "1f15c4890000000d49444154789c6360000002000154a24f5d0000000049454e44ae426082"
    )
)
times = pd.date_range("2000-01-01", periods=3, freq="D")
xr.Dataset(
    {"counts": (("time",), np.full(3, float(len(files))))},
    coords={"time": times},
    attrs={"frequency": "day"},
).to_netcdf(out / "counts.nc")
(out / "freva-results.json").write_text(
    json.dumps(
        [
            {"path": "summary.txt", "caption": "The files"},
            {"path": "dot.png", "caption": "A dot"},
            {"path": "counts.nc", "databrowser": {"project": "hello"}},
        ]
    )
)
print("done")
