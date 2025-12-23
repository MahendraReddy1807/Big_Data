"""Data ingestion module for loading and validating Divvy trip data."""

import logging
from typing import List
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, trim

from ..utils.constants import REQUIRED_COLUMNS

logger = logging.getLogger(__name__)


def validate_schema(df: DataFrame, required_columns: List[str]) -> None:
    """
    Validate that DataFrame contains all required columns.
    
    Args:
        df: DataFrame to validate
        required_columns: List of column names that must be present
        
    Raises:
        ValueError: If any required columns are missing
    """
    df_columns = set(df.columns)
    required_set = set(required_columns)
    missing_columns = required_set - df_columns
    
    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}. "
            f"Found columns: {sorted(df_columns)}"
        )
    
    logger.info(f"Schema validation passed. All {len(required_columns)} required columns present.")


def ingest_trip_data(spark: SparkSession, file_paths: List[str]) -> DataFrame:
    """
    Load and union multiple CSV files into a single DataFrame.
    
    This function:
    1. Reads each CSV file with header and schema inference
    2. Validates that all required columns are present
    3. Unions all DataFrames into a single result
    
    Args:
        spark: SparkSession instance
        file_paths: List of paths to CSV files
        
    Returns:
        Unified DataFrame with all trip records
        
    Raises:
        ValueError: If required columns are missing
        FileNotFoundError: If any file path is invalid
    """
    if not file_paths:
        raise ValueError("No file paths provided")
    
    if len(file_paths) != 4:
        logger.warning(f"Expected 4 files, but received {len(file_paths)}")
    
    logger.info(f"Loading {len(file_paths)} CSV files...")
    
    # Read all CSV files
    dataframes = []
    for i, path in enumerate(file_paths, 1):
        try:
            logger.info(f"Reading file {i}/{len(file_paths)}: {path}")
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(path)
            
            # Validate schema for first file
            if i == 1:
                validate_schema(df, REQUIRED_COLUMNS)
            
            record_count = df.count()
            logger.info(f"  Loaded {record_count:,} records")
            dataframes.append(df)
            
        except Exception as e:
            logger.error(f"Failed to read file {path}: {str(e)}")
            raise
    
    # Union all DataFrames
    logger.info("Unioning all DataFrames...")
    result_df = dataframes[0]
    for df in dataframes[1:]:
        result_df = result_df.unionByName(df)
    
    total_records = result_df.count()
    logger.info(f"Successfully loaded {total_records:,} total records from {len(file_paths)} files")
    
    return result_df
