import subprocess
import tempfile
from pathlib import Path

import yaml

from segmentation.config import FAKELAKE_CONFIGS, find_fakelake


def generate(raw_dir: Path, configs_dir: Path = FAKELAKE_CONFIGS, rows: int | None = None,
             fakelake_bin: str | None = None) -> list[Path]:
    """Run Fakelake on every *.yaml in configs_dir and write the parquet files to raw_dir.

    `rows` overrides info.rows in every config (used by tests for small datasets).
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
            if rows is not None:
                spec["info"]["rows"] = rows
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
