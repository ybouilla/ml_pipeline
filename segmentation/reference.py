"""The drift reference: the features every run is compared with (drift.py).

It is a file chosen on purpose, versioned with DVC, never the first snapshot
that happens to exist. Show it, or promote a run's snapshot to replace it:

    python -m segmentation.reference show
    python -m segmentation.reference promote                    # lake/drift/current.parquet
    python -m segmentation.reference promote --from other.parquet

promote copies the snapshot, then runs `dvc add` when DVC is installed. Then:

    git add drift_reference/customer_features.parquet.dvc
    git commit -m "drift reference: <why>"
    git tag reference-YYYY-MM          # to compare with it later
    dvc push

Only promote a run you trust: from then on, every run is compared with it.
Standard library + pandas only: no DuckDB needed.
"""
import argparse
import hashlib
import shutil
import subprocess
from pathlib import Path

from segmentation.config import FEATURES, REPO_ROOT, default_paths


def describe(path: Path) -> dict:
    import pandas as pd

    df = pd.read_parquet(path)
    return {"path": str(path), "rows": len(df),
            "md5": hashlib.md5(path.read_bytes()).hexdigest(),
            "means": {f: round(float(df[f].mean()), 2) for f in FEATURES if f in df}}


def promote(source: Path, target: Path, run_dvc: bool = True) -> dict:
    """Copy `source` over the reference `target` (after checking it has the features),
    then `dvc add` it when DVC is installed and run_dvc is set."""
    import pandas as pd

    missing = set(FEATURES) - set(pd.read_parquet(source).columns)
    if missing:
        raise ValueError(f"{source} lacks the clustering features {sorted(missing)}")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    info = describe(target)
    dvc = shutil.which("dvc")
    info["dvc_added"] = bool(run_dvc and dvc)
    if info["dvc_added"]:
        subprocess.run([dvc, "add", str(target)], cwd=REPO_ROOT, check=True)
    return info


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("show", help="print the current reference")
    p = sub.add_parser("promote", help="make a feature snapshot the new reference")
    p.add_argument("--from", dest="source", type=Path,
                   default=Path(default_paths().drift_files["current_path"]),
                   help="snapshot to promote (default: this lake's last run)")
    p.add_argument("--no-dvc", action="store_true", help="only copy, do not run `dvc add`")
    args = parser.parse_args()

    target = default_paths().reference
    if args.command == "show":
        if not target.exists():
            raise SystemExit(f"no reference at {target}: run `dvc pull`, or promote a snapshot")
        print(describe(target))
        return
    info = promote(args.source, target, run_dvc=not args.no_dvc)
    print(info)
    if info["dvc_added"]:
        print("\nNext: git add the .dvc file, commit, tag, then `dvc push` (see this module's docstring).")
    else:
        print("\nDVC not run: `dvc add` the file before committing (see readme).")


if __name__ == "__main__":
    main()
