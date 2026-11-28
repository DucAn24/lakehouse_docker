"""Iceberg table maintenance and compaction (Airflow task ``maintain_iceberg_tables``).

    spark-submit jobs/ops/maintain_tables.py [--retain-days 7] [--retain-last 5] [--orphan-days 3]
        [--compact | --no-compact] [--target-file-size-mb 128] [--min-input-files 2]
        [--layer bronze|silver|gold] [--table TABLE]

For every selected table (bronze / silver / gold + monitoring by default):
  rewrite_data_files   bin-pack small data files into --target-file-size-mb files (when --compact)
  rewrite_manifests    compact manifests so query planning stays fast
  expire_snapshots     drop snapshots older than --retain-days (always keeping the last --retain-last)
                       and the data files only those snapshots referenced
  remove_orphan_files  delete files no snapshot references (left by failed writes), older than --orphan-days

Gold tables are written by Trino (dbt) into the same Polaris catalog, so Spark maintains them too.
Tables that do not exist yet are skipped. Exits 1 if any table failed.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

from common.config import create_spark_session, get_logger
from common.tables import LAYERS, MONITORING_TABLES, TABLES, select_tables

logger = get_logger("ops.maintain_tables")


def _cutoff(days: int) -> str:
    # Spark reads TIMESTAMP literals in the session time zone (the JVM's local zone)
    return (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")


def maintain(
    spark: SparkSession,
    table: str,
    retain_days: int,
    retain_last: int,
    orphan_days: int,
    *,
    compact: bool = True,
    target_file_size_mb: int = 128,
    min_input_files: int = 2,
) -> None:
    catalog, name = table.split(".", 1)
    rewritten_files = 0
    added_files = 0
    if compact:
        target_bytes = target_file_size_mb * 1024 * 1024
        compacted = spark.sql(
            f"CALL {catalog}.system.rewrite_data_files("
            f"table => '{name}', "
            f"strategy => 'binpack', "
            f"options => map('target-file-size-bytes', '{target_bytes}', 'min-input-files', '{min_input_files}'))"
        ).first()
        if compacted:
            rewritten_files = compacted["rewritten_data_files_count"]
            added_files = compacted["added_data_files_count"]

    spark.sql(f"CALL {catalog}.system.rewrite_manifests(table => '{name}')")
    expired = spark.sql(
        f"CALL {catalog}.system.expire_snapshots(table => '{name}', "
        f"older_than => TIMESTAMP '{_cutoff(retain_days)}', retain_last => {retain_last})"
    ).first()
    orphans = spark.sql(
        f"CALL {catalog}.system.remove_orphan_files(table => '{name}', older_than => TIMESTAMP '{_cutoff(orphan_days)}')"
    ).count()
    logger.info(
        "%s: compacted %d->%d files, expired %s data files, removed %d orphan files",
        table,
        rewritten_files,
        added_files,
        expired["deleted_data_files_count"] if expired else 0,
        orphans,
    )


def _resolve_tables(layer: str | None, table: str | None) -> list[str]:
    if layer:
        return list(select_tables(layer, table).values())
    all_tables = [t for lyr in TABLES.values() for t in lyr.values()] + list(MONITORING_TABLES.values())
    if table is None:
        return all_tables
    matches = [t for t in all_tables if t.rsplit(".", 1)[-1] == table]
    if not matches:
        raise KeyError(f"Unknown table: {table}")
    return matches


def main() -> None:
    parser = argparse.ArgumentParser(description="Iceberg compaction, snapshot expiry + orphan file cleanup")
    parser.add_argument("--retain-days", type=int, default=7)
    parser.add_argument("--retain-last", type=int, default=5)
    parser.add_argument("--orphan-days", type=int, default=3)
    parser.add_argument("--compact", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--target-file-size-mb", type=int, default=128)
    parser.add_argument("--min-input-files", type=int, default=2)
    parser.add_argument("--layer", choices=LAYERS, default=None)
    parser.add_argument("--table", default=None)
    args = parser.parse_args()

    tables = _resolve_tables(args.layer, args.table)
    spark = create_spark_session("LakehouseMaintenance")
    failed: list[str] = []
    try:
        for table in tables:
            if not spark.catalog.tableExists(table):
                logger.warning("%s does not exist yet -- skipping", table)
                continue
            try:
                maintain(
                    spark,
                    table,
                    args.retain_days,
                    args.retain_last,
                    args.orphan_days,
                    compact=args.compact,
                    target_file_size_mb=args.target_file_size_mb,
                    min_input_files=args.min_input_files,
                )
            except Exception:
                logger.exception("Maintenance of %s failed", table)
                failed.append(table)
    finally:
        spark.stop()
    if failed:
        logger.error("Maintenance failed for: %s", ", ".join(failed))
        sys.exit(1)
    logger.info("Maintenance completed for %d tables", len(tables))


if __name__ == "__main__":
    main()
