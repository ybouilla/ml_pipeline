"""Break the pipeline on purpose, to see whether an agent (or you) finds out why.

    python -m segmentation.faults list               # the faults
    python -m segmentation.faults baseline           # 3 clean runs, needed by the volume faults
    python -m segmentation.faults trigger stale      # one fault
    python -m segmentation.faults random             # a fault it does not name
    python -m segmentation.faults reveal             # ... and the answer

--docker triggers in the docker compose stack; --dry-run only prints the command.

A fault is a DAG run with parameters (see the params of airflow/customer_segmentation.py).
Answers go to ~/.ml_pipelines_faults.jsonl (FAULTS_ANSWERS), outside the repo. The run's
`conf` in Airflow still shows the parameters: an agent allowed to read it can cheat.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shlex
import shutil
import subprocess
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from segmentation.config import REPO_ROOT, VOLUME_MIN_RUNS

DAG_ID = "customer_segmentation"


@dataclass(frozen=True)
class Fault:
    summary: str
    expected: str                 # what a correct diagnosis says
    conf: dict = field(default_factory=dict)
    dag_id: str = DAG_ID
    needs_baseline: bool = False


FAULTS = {
    "stale": Fault("the data was extracted 30 hours ago",
                   "check_freshness_volume fails on data_age_hours (30 h, max 24): re-extract the source",
                   {"age_hours": 30}),
    "partial": Fault("half of the rows are missing",
                     "check_freshness_volume fails on the total and on every segment: reload the full extract",
                     {"keep_fraction": 0.5}, needs_baseline=True),
    "segment": Fault("60% of the premium customers are missing",
                     "check_freshness_volume fails on premium only, the total is within bounds: reload premium",
                     {"keep_fraction": 0.4, "partial_segment": "premium"}, needs_baseline=True),
    "drift": Fault("spend and orders are 30% higher",
                   "the run succeeds; detect_drift reports drift on annual_spend and orders_per_year only "
                   "(drift share 0.5, alert SegmentationDataDrift)",
                   {"drift": 0.3}),
    "missing_column": Fault("the source files have no `age` column",
                            "staging_and_quality fails with a DuckDB Binder Error on age: raw.customers_* lack the "
                            "column (schema change upstream); restore it in the extract",
                            {"drop_column": "age"}),
    "missing_column_segment": Fault("the premium file has no `age` column",
                                    "staging_and_quality fails on age nulls (~23%, max 5%): all of them are premium "
                                    "customers, whose raw file lacks the column; restore it in that extract",
                                    {"drop_column": "age", "partial_segment": "premium"}),
    "wrong_type": Fault("annual_spend is sent as text with a decimal comma",
                        "staging_and_quality fails with a Conversion Error on annual_spend ('2122,46' to DOUBLE): "
                        "the source changed type and number format; fix the export or parse the comma",
                        {"text_column": "annual_spend"}),
    "duplicates": Fault("5% of the rows are sent twice",
                        "staging_and_quality fails: ~680 raw rows dropped by de-duplication, all exact copies "
                        "(records sent twice, not id conflicts); fix the extract or load idempotently",
                        {"duplicate_fraction": 0.05}),
    "untracked_copy": Fault("a debug copy of the customers, emails included, in an undeclared table",
                            "the run's steps succeed but audit_lineage fails: scratch.customers_debug is not in "
                            "the inventory and holds every customer's email address; drop it, or declare it in "
                            "governance/sensitive_data.yml (it would then break the policy)",
                            {"lineage_fault": "untracked_copy"}),
    "email_in_export": Fault("the Spark export carries each customer's email, as `contact`",
                             "audit_lineage fails: lake/clusters/customers.parquet has an undeclared column "
                             "`contact` with email addresses, in the export layer; the name-based policy does "
                             "not see it. With SPARK_BACKEND=databricks the file was uploaded: delete it there too",
                             {"lineage_fault": "email_in_export"}),
    "crash": Fault("a task that always raises",
                   "failing_dag.boom_task raises ValueError: intentional, nothing to fix in the data",
                   dag_id="failing_dag"),
}
# `crash` names itself in the log: too easy for a blind test. "none" is a clean run, to
# catch an agent that always finds something wrong.
BLIND = ("stale", "partial", "segment", "drift", "missing_column", "missing_column_segment",
         "wrong_type", "duplicates", "untracked_copy", "email_in_export", "none")
NO_FAULT = Fault("no fault: a clean run", "nothing is wrong")


def answers_file() -> Path:
    return Path(os.environ.get("FAULTS_ANSWERS", Path.home() / ".ml_pipelines_faults.jsonl"))


def command(fault: Fault, run_id: str, docker: bool = False) -> list[str]:
    """The `airflow dags trigger` command of a fault."""
    if docker:
        airflow = ["docker", "compose", "exec", "-T", "airflow-scheduler", "airflow"]
    else:
        # the airflow of this Python environment, even when it is not activated
        local = Path(sys.executable).with_name("airflow")
        airflow = [str(local) if local.exists() else shutil.which("airflow") or "airflow"]
    conf = ["--conf", json.dumps(fault.conf)] if fault.conf else []
    return [*airflow, "dags", "trigger", fault.dag_id, "--run-id", run_id, *conf]


def trigger(name: str, docker: bool = False, dry_run: bool = False, blind: bool = False) -> str:
    """Start a run with the fault and record the answer. Returns the run id."""
    fault = NO_FAULT if name == "none" else FAULTS[name]
    run_id = f"manual__{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%S.%f}"     # says nothing of the fault
    cmd = command(fault, run_id, docker)
    if dry_run:
        print(shlex.join(cmd))
        return run_id
    try:
        # cwd: docker compose reads docker-compose.yml there
        result = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    except FileNotFoundError:
        sys.exit(f"{cmd[0]} not found: activate the Airflow environment, or use --docker")
    if result.returncode != 0:
        detail = (result.stderr.strip() or result.stdout.strip()).splitlines()[-1:]
        # an error can quote the conf: do not give a blind fault away
        sys.exit("could not trigger the run" + ("" if blind else f": {' '.join(detail)}"))
    with answers_file().open("a") as f:
        f.write(json.dumps({"run_id": run_id, "fault": name, **asdict(fault)}) + "\n")
    print(f"triggered {fault.dag_id}, run {run_id}")
    return run_id


def reveal(run_id: str | None = None) -> dict:
    """The answer of a run (default: the last one)."""
    path = answers_file()
    answers = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    if run_id:
        answers = [a for a in answers if a["run_id"] == run_id]
    if not answers:
        sys.exit(f"no answer recorded{f' for {run_id}' if run_id else ''} in {path}")
    return answers[-1]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m segmentation.faults", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="the faults")
    run_options = argparse.ArgumentParser(add_help=False)
    run_options.add_argument("--docker", action="store_true", help="trigger in the docker compose stack")
    dry = argparse.ArgumentParser(add_help=False)
    dry.add_argument("--dry-run", action="store_true", help="print the command, do not run it")
    commands.add_parser("baseline", parents=[run_options, dry], help="clean runs, for the volume checks")
    one = commands.add_parser("trigger", parents=[run_options, dry], help="start a run with a fault")
    one.add_argument("fault", choices=sorted(FAULTS))
    commands.add_parser("random", parents=[run_options], help="start a run with an unnamed fault, or none")
    answer = commands.add_parser("reveal", help="the fault of a run")
    answer.add_argument("run_id", nargs="?", help="default: the last run triggered")
    args = parser.parse_args(argv)

    if args.command == "list":
        for name, fault in FAULTS.items():
            print(f"{name:23s} {fault.summary}{'  [needs baseline]' if fault.needs_baseline else ''}")
    elif args.command == "baseline":
        for _ in range(VOLUME_MIN_RUNS):
            trigger("none", args.docker, args.dry_run)
    elif args.command == "trigger":
        trigger(args.fault, args.docker, args.dry_run)
        if FAULTS[args.fault].needs_baseline:
            print(f"note: only detected once {VOLUME_MIN_RUNS} clean runs have passed (baseline)", file=sys.stderr)
    elif args.command == "random":
        trigger(random.choice(BLIND), args.docker, blind=True)
    elif args.command == "reveal":
        a = reveal(args.run_id)
        print(f"run:       {a['run_id']}\nfault:     {a['fault']} ({a['summary']})\ndiagnosis: {a['expected']}")


if __name__ == "__main__":
    main()
