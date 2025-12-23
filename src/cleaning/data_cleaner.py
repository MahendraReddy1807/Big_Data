"""Data cleaning module for validating and cleaning trip data."""

import logging
from typing import List, Tuple
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, to_timestamp, hour, minute, second

from ..utils.constants import GARBAGE_VALUES, MAX_TRIP_DURATION_MINUTES

logger = logging.getLogger(__name__)


def trim_string_columns(df: DataFrame) -> DataFrame:
    """
    Trim leading and trailing whitespace from all string columns.
    
    Args:
        df: Input DataFrame
        
    Returns:
        DataFrame with trimmed string columns
    """
    logger.info("Trimming whitespace from string columns...")
    
    # Get string columns
    string_cols = [col_name for col_name, col_type in df.dtypes if col_type == "string"]
    
    # Apply trim to each string column
    for col_name in string_cols:
        df = df.withColumn(col_name, trim(col(col_name)))
    
    logger.info(f"Trimmed {len(string_cols)} string columns")
    return df


def parse_timestamps(df: DataFrame) -> DataFrame:
    """
    Parse timestamp columns and calculate trip duration.
    
    Args:
        df: Input DataFrame with started_at and ended_at columns
        
    Returns:
        DataFrame with parsed timestamps and trip_duration_min column
    """
    logger.info("Parsing timestamps and calculating trip duration...")
    
    df = (df
          .withColumn("started_at_ts", to_timestamp(col("started_at")))
          .withColumn("ended_at_ts", to_timestamp(col("ended_at")))
          .withColumn("trip_duration_min",
                     (col("ended_at_ts").cast("long") - col("started_at_ts").cast("long")) / 60.0)
    )
    
    return df


def clean_trip_data(df: DataFrame, garbage_values: List[str] = GARBAGE_VALUES) -> Tuple[DataFrame, dict]:
    """
    Apply comprehensive cleaning rules to trip data.
    
    Cleaning steps:
    1. Trim whitespace from string columns
    2. Parse timestamps and calculate duration
    3. Remove records with null mandatory fields
    4. Remove records with garbage values in key string fields
    5. Remove records with invalid timestamps (started_at >= ended_at)
    6. Remove records with placeholder timestamps (00:00:00)
    7. Remove records with invalid trip duration (<=0 or >24 hours)
    8. Remove records with null station IDs
    
    Args:
        df: Raw trip DataFrame
        garbage_values: List of invalid string values
        
    Returns:
        Tuple of (cleaned DataFrame, metrics dict)
    """
    source_count = df.count()
    logger.info(f"Starting data cleaning. Source records: {source_count:,}")
    
    # Step 1: Trim whitespace
    df = trim_string_columns(df)
    
    # Step 2: Parse timestamps and calculate duration
    df = parse_timestamps(df)
    
    # Step 3: Remove rows with null mandatory fields
    logger.info("Removing records with null mandatory fields...")
    df = df.dropna(subset=["ride_id", "rideable_type", "started_at_ts", "ended_at_ts"])
    after_null_removal = df.count()
    logger.info(f"  After null removal: {after_null_removal:,} records ({source_count - after_null_removal:,} removed)")
    
    # Step 4: Remove garbage values in key string fields
    logger.info("Removing records with garbage values in key fields...")
    df = df.filter(~col("rideable_type").isin(garbage_values))
    df = df.filter(~col("member_casual").isin(garbage_values))
    after_garbage_removal = df.count()
    logger.info(f"  After garbage removal: {after_garbage_removal:,} records ({after_null_removal - after_garbage_removal:,} removed)")
    
    # Step 5: Validate timestamp ordering (started_at < ended_at)
    logger.info("Validating timestamp ordering...")
    df = df.filter(col("started_at_ts") < col("ended_at_ts"))
    after_timestamp_validation = df.count()
    logger.info(f"  After timestamp validation: {after_timestamp_validation:,} records ({after_garbage_removal - after_timestamp_validation:,} removed)")
    
    # Step 6: Remove placeholder timestamps (00:00:00)
    logger.info("Removing placeholder timestamps (00:00:00)...")
    df = df.filter(
        ~((hour("started_at_ts") == 0) & (minute("started_at_ts") == 0) & (second("started_at_ts") == 0))
    )
    df = df.filter(
        ~((hour("ended_at_ts") == 0) & (minute("ended_at_ts") == 0) & (second("ended_at_ts") == 0))
    )
    after_placeholder_removal = df.count()
    logger.info(f"  After placeholder removal: {after_placeholder_removal:,} records ({after_timestamp_validation - after_placeholder_removal:,} removed)")
    
    # Step 7: Validate trip duration (positive and <= 24 hours)
    logger.info(f"Validating trip duration (0 < duration <= {MAX_TRIP_DURATION_MINUTES} minutes)...")
    df = df.filter(
        (col("trip_duration_min") > 0) & (col("trip_duration_min") <= MAX_TRIP_DURATION_MINUTES)
    )
    after_duration_validation = df.count()
    logger.info(f"  After duration validation: {after_duration_validation:,} records ({after_placeholder_removal - after_duration_validation:,} removed)")
    
    # Step 8: Remove records with null station IDs
    logger.info("Removing records with null station IDs...")
    df = df.dropna(subset=["start_station_id", "end_station_id"])
    clean_count = df.count()
    logger.info(f"  After station ID validation: {clean_count:,} records ({after_duration_validation - clean_count:,} removed)")
    
    # Calculate cleanliness metrics
    cleanliness_pct = (clean_count / source_count) * 100 if source_count > 0 else 0.0
    
    metrics = {
        "source_count": source_count,
        "clean_count": clean_count,
        "removed_count": source_count - clean_count,
        "cleanliness_pct": cleanliness_pct
    }
    
    logger.info(f"\n{'='*60}")
    logger.info(f"DATA CLEANING SUMMARY")
    logger.info(f"{'='*60}")
    logger.info(f"Source records:        {source_count:,}")
    logger.info(f"Cleaned records:       {clean_count:,}")
    logger.info(f"Removed records:       {metrics['removed_count']:,}")
    logger.info(f"Data cleanliness:      {cleanliness_pct:.2f}%")
    logger.info(f"{'='*60}\n")
    
    return df, metrics


def display_cleanliness_metrics(metrics: dict) -> None:
    """
    Display data cleanliness metrics in a readable format and save to file.
    
    Args:
        metrics: Dictionary with cleanliness metrics
    """
    print("\n" + "="*80)
    print("DATA CLEANLINESS METRICS")
    print("="*80)
    print(f"Source row count        : {metrics['source_count']:,}")
    print(f"Cleaned row count       : {metrics['clean_count']:,}")
    print(f"Removed row count       : {metrics['removed_count']:,}")
    print(f"Data cleanliness percent: {metrics['cleanliness_pct']:.2f}%")
    
    # Save metrics to text file
    try:
        import os
        os.makedirs("output", exist_ok=True)
        with open("output/cleanliness_metrics.txt", "w") as f:
            f.write("DATA CLEANLINESS METRICS\n")
            f.write("="*80 + "\n")
            f.write(f"Source row count        : {metrics['source_count']:,}\n")
            f.write(f"Cleaned row count       : {metrics['clean_count']:,}\n")
            f.write(f"Removed row count       : {metrics['removed_count']:,}\n")
            f.write(f"Data cleanliness percent: {metrics['cleanliness_pct']:.2f}%\n")
            f.write("="*80 + "\n")
        print("✓ Cleanliness metrics saved to: output/cleanliness_metrics.txt")
    except Exception as e:
        print(f"⚠️  Warning: Could not save cleanliness metrics to file: {e}")
    
    print("="*80 + "\n")
