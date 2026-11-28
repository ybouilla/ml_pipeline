import subprocess
import tempfile
from pathlib import Path

import yaml

from segmentation.config import FAKELAKE_CONFIGS, find_fakelake


# Columns scaled by `drift`: customers spend more and order more often.
DRIFTED_COLUMNS = ("annual_spend", "orders_per_year")

# Data profiles. "clean": the configs as they are, 4 well separated segments (ARI 1.0).
# "hard": closer to real customers. Each segment's ranges widen into its neighbours'
# (overlap), then after generation, with a fixed seed: every feature gets jitter, a few
# customers become extreme outliers, and some behave like another segment while keeping
# their true label (ambiguous customers). Values stay inside quality.RANGES.
FEATURE_COLUMNS = ("annual_spend", "orders_per_year", "age", "days_since_last_order")
PROFILES = {
    "clean": None,
    # Calibrated to stay learnable: log(spend, orders, recency) + KMeans k=4 reaches ARI 0.86,
    # while the silhouette-driven search picks k=2 (outliers vs the rest, ARI 0.00).
    "hard": {"overlap": 0.25,    # each range widens by 25% of its width on both sides
             "jitter": 0.08,     # multiplicative noise, standard deviation 8%
             "outliers": 0.02,   # share of customers with extreme spend / orders
             "swap": 0.03,       # share of customers with another segment's behaviour
             "seed": 42},
}
LIMITS = {"annual_spend": (0.0, None), "orders_per_year": (1, None), "age": (18, 100),
          "days_since_last_order": (0, None)}   # same as quality.RANGES


def apply_overlap(spec: dict, overlap: float) -> dict:
    """Widen the [min, max] range of every feature by `overlap` x its width on each side."""
    for column in spec["columns"]:
        if column["name"] in FEATURE_COLUMNS:
            width = column["max"] - column["min"]
            low, high = LIMITS[column["name"]]
            new_min, new_max = column["min"] - overlap * width, column["max"] + overlap * width
            new_min = max(new_min, low) if low is not None else new_min
            new_max = min(new_max, high) if high is not None else new_max
            if isinstance(column["min"], int):
                new_min, new_max = int(round(new_min)), int(round(new_max))
            column["min"], column["max"] = new_min, new_max
    return spec


def add_noise(files: list[Path], jitter: float, outliers: float, swap: float, seed: int) -> None:
    """Rewrite the segment files with jitter, outliers and ambiguous customers (see PROFILES)."""
    import numpy as np
    import pandas as pd

    rng = np.random.default_rng(seed)
    frames = [pd.read_parquet(f) for f in files]
    data = pd.concat(frames, ignore_index=True)
    origin = np.repeat(np.arange(len(files)), [len(f) for f in frames])

    # ambiguous customers: features copied from a random customer of another segment
    n_swap = int(swap * len(data))
    rows = rng.choice(len(data), n_swap, replace=False)
    for r in rows:
        others = np.flatnonzero(data["segment"].to_numpy() != data.at[r, "segment"])
        data.loc[r, list(FEATURE_COLUMNS)] = data.loc[rng.choice(others), list(FEATURE_COLUMNS)].to_numpy()

    # jitter on every feature (missing ages stay missing)
    for col in FEATURE_COLUMNS:
        values = data[col].astype(float)
        data[col] = values * rng.normal(1.0, jitter, len(data))

    # outliers: a few customers spend and order far more than their segment
    out = rng.choice(len(data), int(outliers * len(data)), replace=False)
    data.loc[out, "annual_spend"] = data.loc[out, "annual_spend"] * rng.uniform(3, 8, len(out))
    data.loc[out, "orders_per_year"] = data.loc[out, "orders_per_year"] * rng.uniform(2, 4, len(out))

    for col, (low, high) in LIMITS.items():
        data[col] = data[col].clip(lower=low, upper=high)
    for col in ("orders_per_year", "age", "days_since_last_order"):
        data[col] = data[col].round().astype("Int32")
    for i, (f, frame) in enumerate(zip(files, frames)):
        data.loc[origin == i, frame.columns].reset_index(drop=True).to_parquet(f, index=False)


def apply_drift(spec: dict, drift: float) -> dict:
    """Multiply the [min, max] range of DRIFTED_COLUMNS by (1 + drift)."""
    for column in spec["columns"]:
        if column["name"] in DRIFTED_COLUMNS:
            for bound in ("min", "max"):
                value = column[bound] * (1 + drift)
                column[bound] = value if isinstance(column[bound], float) else int(round(value))
    return spec


def generate(raw_dir: Path, configs_dir: Path = FAKELAKE_CONFIGS, rows: int | None = None,
             fakelake_bin: str | None = None, drift: float = 0.0, profile: str = "clean") -> list[Path]:
    """Run Fakelake on every *.yaml in configs_dir and write the parquet files to raw_dir.

    `rows` overrides info.rows in every config (used by tests for small datasets).
    `drift` > 0 simulates a data drift (see apply_drift), e.g. 0.3 = +30%.
    `profile` "hard": overlapping, noisy segments (see PROFILES).
    """
    if profile not in PROFILES:
        raise ValueError(f"profile {profile!r}: expected one of {sorted(PROFILES)}")
    settings = PROFILES[profile]
    configs = sorted(configs_dir.glob("*.yaml"))
    if not configs:
        raise FileNotFoundError(f"no Fakelake config in {configs_dir}")
    fakelake_bin = fakelake_bin or find_fakelake()
    raw_dir.mkdir(parents=True, exist_ok=True)

    outputs = []
    with tempfile.TemporaryDirectory() as tmp:
        for config in configs:
            spec = yaml.safe_load(config.read_text())
            if rows is not None or drift or settings:
                if rows is not None:
                    spec["info"]["rows"] = rows
                if settings:
                    apply_overlap(spec, settings["overlap"])
                if drift:
                    apply_drift(spec, drift)
                config = Path(tmp) / config.name
                config.write_text(yaml.safe_dump(spec))

            output = raw_dir / f"{spec['info']['output_name']}.parquet"
            output.unlink(missing_ok=True)
            # Fakelake writes into the current directory.
            result = subprocess.run([fakelake_bin, "generate", str(config)], cwd=raw_dir,
                                    capture_output=True, text=True)
            if result.returncode != 0 or not output.exists():
                raise RuntimeError(f"fakelake failed on {config.name}: {result.stderr.strip()}")
            outputs.append(output)
    if settings:
        add_noise(outputs, settings["jitter"], settings["outliers"], settings["swap"], settings["seed"])
    return outputs
