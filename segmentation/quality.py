"""Data quality checks on staging.customers (run before building features)."""

# feature -> (min, max) allowed values, None = no bound
RANGES = {
    "annual_spend": (0, None),
    "orders_per_year": (1, None),
    "age": (18, 100),
    "days_since_last_order": (0, None),
}


class DataQualityError(Exception):
    pass


def check_staging(con, max_null_rate: float = 0.05) -> list[str]:
    """Return a list of human-readable problems (empty list = data is fine)."""
    problems = []

    n_rows, n_ids = con.execute(
        "SELECT count(*), count(DISTINCT customer_id) FROM staging.customers"
    ).fetchone()
    if n_rows == 0:
        return ["staging.customers is empty"]
    if n_ids != n_rows:
        problems.append(f"customer_id not unique: {n_rows - n_ids} duplicates")

    tables = [t for (t,) in con.execute(
        "SELECT 'raw.' || table_name FROM information_schema.tables "
        "WHERE table_schema = 'raw' AND table_name LIKE 'customers_%'"
    ).fetchall()]
    raw = " UNION ALL BY NAME ".join(f"SELECT * FROM {t}" for t in tables)
    n_raw, n_distinct = con.execute(
        f"SELECT count(*), (SELECT count(*) FROM (SELECT DISTINCT * FROM ({raw}))) FROM ({raw})"
    ).fetchone()
    if n_raw != n_rows:
        # a row sent twice, or two different customers given the same id: not the same fix
        copies, conflicts = n_raw - n_distinct, n_distinct - n_rows
        causes = [f"{copies} exact copies of another row (records sent twice)" if copies else "",
                  f"{conflicts} rows sharing a customer_id with different values (overlapping id ranges)"
                  if conflicts else ""]
        problems.append(f"{n_raw - n_rows} raw rows dropped by de-duplication: "
                        + ", ".join(c for c in causes if c))

    for column, (low, high) in RANGES.items():
        null_rate = con.execute(
            f"SELECT avg(CASE WHEN {column} IS NULL THEN 1.0 ELSE 0.0 END) FROM staging.customers"
        ).fetchone()[0]
        if null_rate > max_null_rate:
            problems.append(f"{column}: {null_rate:.1%} nulls (max {max_null_rate:.0%})")

        conditions = []
        if low is not None:
            conditions.append(f"{column} < {low}")
        if high is not None:
            conditions.append(f"{column} > {high}")
        n_out = con.execute(
            f"SELECT count(*) FROM staging.customers WHERE {' OR '.join(conditions)}"
        ).fetchone()[0]
        if n_out:
            problems.append(f"{column}: {n_out} values outside [{low}, {high}]")

    return problems


def assert_quality(con, max_null_rate: float = 0.05) -> None:
    problems = check_staging(con, max_null_rate)
    if problems:
        raise DataQualityError("; ".join(problems))
