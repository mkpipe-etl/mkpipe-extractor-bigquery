from typing import Optional

from mkpipe.models import ConnectionConfig, ExtractResult, TableConfig
from mkpipe.spark.base import BaseExtractor
from mkpipe.utils import get_logger

JAR_PACKAGES = ['com.google.cloud.spark:spark-bigquery-with-dependencies_2.13:0.44.1']

logger = get_logger(__name__)


class BigQueryExtractor(BaseExtractor, variant='bigquery'):
    def __init__(self, connection: ConnectionConfig):
        self.connection = connection
        self.project = connection.database
        self.dataset = connection.schema
        self.credentials_file = connection.credentials_file
        self._billing_project_id = (
            connection.extra.get('billing_project') if connection.extra else None
        )

    def _billing_project(self) -> str:
        """Resolve the billing/quota project for BigQuery API calls.

        Priority: connection.extra.billing_project > credentials JSON project_id > self.project
        """
        if self._billing_project_id:
            return self._billing_project_id

        # Try to read project_id from service account JSON
        if self.credentials_file:
            import json
            from pathlib import Path

            creds_path = Path(self.credentials_file)
            if creds_path.exists():
                try:
                    with open(creds_path) as f:
                        creds = json.load(f)
                    project_id = creds.get('project_id')
                    if project_id:
                        return project_id
                except Exception:
                    pass

        return self.project

    def detect_tz_aware(self, table, spark):
        """BigQuery TIMESTAMP is UTC; DATETIME users set iterate_column_tz='naive'."""
        return table.iterate_column_type == 'datetime'


    def watermark_literal(self, value, table, spark=None):
        if value.endswith('+00'):
            return f"TIMESTAMP('{value}')"
        return f"'{value}'"
    def extract(
        self, table: TableConfig, spark, last_point: Optional[str] = None
    ) -> ExtractResult:
        logger.info(
            {
                'table': table.target_name,
                'status': 'extracting',
                'replication_method': table.replication_method.value,
            }
        )

        reader = (
            spark.read.format('bigquery')
            .option('project', self.project)
            .option('dataset', self.dataset)
            .option('table', table.name)
        )

        if self.credentials_file:
            reader = reader.option('credentialsFile', self.credentials_file)
            # When reading from a different project (e.g. public datasets),
            # parentProject must point to the billing project from credentials.
            reader = reader.option('parentProject', self._billing_project())

        if table.partitions_count:
            reader = reader.option('maxParallelism', str(table.partitions_count))

        has_static_bounds = table.filter_lower_bound is not None or table.filter_upper_bound is not None
        columns = table.iterate_columns
        is_multi = table.is_multi_iterate_column

        if (
            table.replication_method.value == 'incremental'
            and table.iterate_column
            and has_static_bounds
        ):
            col_conditions = []
            for col in columns:
                parts = []
                if table.filter_lower_bound is not None:
                    if table.iterate_column_type == 'int':
                        parts.append(f'{col} >= {table.filter_lower_bound}')
                    else:
                        parts.append(f"{col} >= '{table.filter_lower_bound}'")
                if table.filter_upper_bound is not None:
                    if table.iterate_column_type == 'int':
                        parts.append(f'{col} < {table.filter_upper_bound}')
                    else:
                        parts.append(f"{col} < '{table.filter_upper_bound}'")
                col_conditions.append('(' + ' AND '.join(parts) + ')')
            if is_multi:
                filter_expr = ' OR '.join(col_conditions)
            else:
                filter_expr = ' AND '.join(parts)
            reader = reader.option('filter', filter_expr)
            write_mode = 'append'
        elif (
            table.replication_method.value == 'incremental'
            and last_point
            and table.iterate_column
        ):
            last_point = self.normalize_watermark(last_point, table, spark)
            lp_literal = self.watermark_literal(last_point, table, spark)
            if is_multi:
                or_parts = []
                for col in columns:
                    if table.iterate_column_type == 'int':
                        or_parts.append(f'{col} >= {last_point}')
                    else:
                        or_parts.append(f'{col} >= {lp_literal}')
                filter_expr = ' OR '.join(or_parts)
            else:
                if table.iterate_column_type == 'int':
                    filter_expr = f"{columns[0]} >= {last_point}"
                else:
                    filter_expr = f"{columns[0]} >= {lp_literal}"
            reader = reader.option('filter', filter_expr)
            write_mode = 'append'
        else:
            write_mode = 'overwrite'

        df = reader.load()

        if (
            table.replication_method.value == 'incremental'
            and table.iterate_column
        ):
            # Column-pruned agg doubles as the empty check: on an empty df
            # all max values come back as None.
            from pyspark.sql import functions as F

            tz_aware = self.resolve_tz_aware(table, spark)
            max_exprs = [
                (
                    F.max(F.unix_micros(c)).alias(f'_mk_m{i}')
                    if tz_aware
                    else F.max(c).alias(f'_mk_m{i}')
                )
                for i, c in enumerate(columns)
            ]
            row = df.agg(*max_exprs).first()
            values = [row[f'_mk_m{i}'] for i in range(len(columns))]
            values = [v for v in values if v is not None]
            if not values:
                if write_mode == 'overwrite':
                    logger.info({'table': table.target_name, 'status': 'empty_source_initial_load'})
                    return ExtractResult(df=df, write_mode=write_mode)
                logger.info({'table': table.target_name, 'status': 'no_new_data'})
                return ExtractResult(df=None, write_mode=write_mode)
            last_point_value = self.format_watermark(max(values), table, spark)
        else:
            if not df.take(1):
                logger.info({'table': table.target_name, 'status': 'empty_source_initial_load'})
            last_point_value = None

        logger.info(
            {
                'table': table.target_name,
                'status': 'extracted',
                'write_mode': write_mode,
            }
        )

        return ExtractResult(
            df=df, write_mode=write_mode, last_point_value=last_point_value
        )
