"""Performance optimization utilities."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col

logger = logging.getLogger(__name__)


def cache_dataframe(df: DataFrame, name: str = "DataFrame") -> DataFrame:
    """
    Cache a DataFrame in memory for reuse.
    
    Args:
        df: DataFrame to cache
        name: Name for logging purposes
        
    Returns:
        Cached DataFrame
    """
    logger.info(f"Caching {name} for reuse...")
    df = df.cache()
    # Trigger caching by counting
    count = df.count()
    logger.info(f"  Cached {count:,} records")
    return df


def unpersist_dataframe(df: DataFrame, name: str = "DataFrame") -> None:
    """
    Remove a DataFrame from cache.
    
    Args:
        df: DataFrame to unpersist
        name: Name for logging purposes
    """
    logger.info(f"Unpersisting {name} from cache...")
    df.unpersist()


def prune_columns(df: DataFrame, columns_to_keep: list) -> DataFrame:
    """
    Select only required columns to reduce memory footprint.
    
    Args:
        df: Input DataFrame
        columns_to_keep: List of column names to keep
        
    Returns:
        DataFrame with only specified columns
    """
    logger.info(f"Pruning columns (keeping {len(columns_to_keep)} of {len(df.columns)})...")
    return df.select(*columns_to_keep)


def write_partitioned_parquet(df: DataFrame, output_path: str, partition_col: str) -> None:
    """
    Write DataFrame to Parquet format with partitioning.
    
    Args:
        df: DataFrame to write
        output_path: Output directory path
        partition_col: Column to partition by
    """
    logger.info(f"Writing partitioned Parquet to {output_path}...")
    logger.info(f"  Partitioning by: {partition_col}")
    
    df.write.partitionBy(partition_col).mode("overwrite").parquet(output_path)
    
    logger.info(f"  Successfully wrote data to {output_path}")
