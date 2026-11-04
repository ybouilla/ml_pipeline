import subprocess
import tempfile
from pathlib import Path

import yaml

from segmentation.config import FAKELAKE_CONFIGS, find_fakelake


# Columns scaled by `drift`: customers spend more and order more often.
DRIFTED_COLUMNS = ("annual_spend", "orders_per_year")


def apply_drift(spec: dict, drift: float) -> dict:
    """Multiply the [min, max] range of DRIFTED_COLUMNS by (1 + drift)."""
    for column in spec["columns"]:
        if column["name"] in DRIFTED_COLUMNS:
            for bound in ("min", "max"):
                value = column[bound] * (1 + drift)
                column[bound] = value if isinstance(column[bound], float) else int(round(value))
    return spec


def generate(raw_dir: Path, configs_dir: Path = FAKELAKE_CONFIGS, rows: int | None = None,
             fakelake_bin: str | None = None, drift: float = 0.0) -> list[Path]:
    """Run Fakelake on every *.yaml in configs_dir and write the parquet files to raw_dir.

    `rows` overrides info.rows in every config (used by tests for small datasets).
    `drift` > 0 simulates a data drift (see apply_drift), e.g. 0.3 = +30%.
    """
    configs = sorted(configs_dir.glob("*.yaml"))
    if not configs:
        raise FileNotFoundError(f"no Fakelake config in {configs_dir}")
    fakelake_bin = fakelake_bin or find_fakelake()
    raw_dir.mkdir(parents=True, exist_ok=True)

    outputs = []
    with tempfile.TemporaryDirectory() as tmp:
        for config in configs:
            spec = yaml.safe_load(config.read_text())
            if rows is not None or drift:
                if rows is not None:
                    spec["info"]["rows"] = rows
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
    return outputs
