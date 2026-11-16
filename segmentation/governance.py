"""Sensitive data inventory (governance/sensitive_data.yml) and lineage datasets.

    python -m segmentation.governance              # print the inventory per class

The DAG declares what each task reads and writes with `lineage(...)`: OpenLineage
datasets (sent to Marquez by Airflow's OpenLineage provider) whose schema carries
each column's sensitivity class. Without the provider installed, `lineage()`
returns [] and the DAG runs without lineage.

Standard library + PyYAML only at import (the DAG file imports this module).
"""
import functools
from pathlib import Path

import yaml

from segmentation.config import FAKELAKE_CONFIGS, REPO_ROOT

INVENTORY = REPO_ROOT / "governance" / "sensitive_data.yml"
PRODUCER = "https://github.com/ybouilla/ml_pipelines"
FACET_SCHEMA_URL = PRODUCER + "/blob/master/governance/sensitive_data.yml"


@functools.lru_cache(maxsize=1)
def load_inventory(path: Path = INVENTORY) -> dict:
    return yaml.safe_load(Path(path).read_text())


def segments() -> list[str]:
    """customers_premium.yaml -> premium, ... (the {segment} placeholder)."""
    return sorted(p.stem.removeprefix("customers_") for p in FAKELAKE_CONFIGS.glob("customers_*.yaml"))


def datasets(inventory: dict | None = None) -> list[dict]:
    """Inventory datasets with {segment} expanded: one entry per real dataset."""
    out = []
    for entry in (inventory or load_inventory())["datasets"]:
        names = ([entry["name"].format(segment=s) for s in segments()]
                 if "{segment}" in entry["name"] else [entry["name"]])
        out += [{**entry, "name": name} for name in names]
    return out


def find(name: str) -> dict:
    matches = [d for d in datasets() if d["name"] == name]
    if not matches:
        raise KeyError(f"{name} is not in {INVENTORY.relative_to(REPO_ROOT)}: declare it there first")
    return matches[0]


def policy_violations(inventory: dict | None = None) -> list[str]:
    """Columns whose class is not allowed in their dataset's layer, and unknown classes."""
    inventory = inventory or load_inventory()
    classes, policy = inventory["classes"], inventory.get("policy", {})
    problems = []
    for d in datasets(inventory):
        for column, cls in d["columns"].items():
            if cls not in classes:
                problems.append(f"{d['name']}.{column}: unknown class {cls!r}")
            elif cls in policy and d["layer"] not in policy[cls]:
                problems.append(f"{d['name']}.{column}: {cls} not allowed in layer {d['layer']!r} "
                                f"(only {policy[cls]})")
    for report, spec in inventory.get("reports", {}).items():
        for cls in spec["contains"]:
            if cls in policy:
                problems.append(f"report {report}: contains {cls}, allowed only in {policy[cls]}")
    return problems


# ---------- OpenLineage ----------

@functools.lru_cache(maxsize=1)
def _sensitive_facet_class():
    import attr
    from openlineage.client.facet import BaseFacet

    @attr.s
    class SensitiveDataDatasetFacet(BaseFacet):
        """Custom facet: the inventory entry (layer, column classes, where copies live)."""
        layer: str = attr.ib(default="")
        columns: dict = attr.ib(factory=dict)
        storedIn: list = attr.ib(factory=list)

        @staticmethod
        def _get_schema() -> str:
            return FACET_SCHEMA_URL

    return SensitiveDataDatasetFacet


def ol_dataset(name: str):
    """The OpenLineage dataset of inventory entry `name`, or None without the provider.
    Each schema field's description is its class, e.g. "direct_identifier [PII]"."""
    try:
        from openlineage.client.facet import SchemaDatasetFacet, SchemaField
        from openlineage.client.run import Dataset
    except ImportError:
        return None
    entry, classes = find(name), load_inventory()["classes"]

    def describe(cls):
        tag = classes[cls].get("marquez_tag")
        return f"{cls} [{tag}]" if tag else cls

    return Dataset(
        namespace=entry["namespace"],
        name=entry["name"],
        facets={
            "schema": SchemaDatasetFacet(fields=[SchemaField(name=c, type=None, description=describe(cls))
                                                 for c, cls in entry["columns"].items()]),
            "sensitiveData": _sensitive_facet_class()(layer=entry["layer"], columns=dict(entry["columns"]),
                                                      storedIn=list(entry.get("stored_in", []))),
        },
    )


def lineage(*names: str) -> list:
    """OpenLineage datasets for a task's inlets or outlets ([] without the provider).
    A name with {segment} stands for all four segment datasets."""
    expanded = []
    for n in names:
        expanded += [n.format(segment=s) for s in segments()] if "{segment}" in n else [n]
    found = [ol_dataset(n) for n in expanded]
    return [d for d in found if d is not None]


def main() -> None:
    inventory = load_inventory()
    by_class: dict[str, list[str]] = {}
    for d in datasets(inventory):
        for column, cls in d["columns"].items():
            by_class.setdefault(cls, []).append(f"{d['name']}.{column}")
    for cls, spec in inventory["classes"].items():
        cols = by_class.get(cls, [])
        print(f"{cls} ({spec['description']}): {len(cols)} column(s)")
        for c in cols:
            print(f"    {c}")
    problems = policy_violations(inventory)
    print("\npolicy: " + ("OK" if not problems else "\n  ".join(["VIOLATIONS", *problems])))


if __name__ == "__main__":
    main()
