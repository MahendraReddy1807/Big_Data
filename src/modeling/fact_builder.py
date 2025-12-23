"""Fact table builder for creating Fact_Trips."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_date, date_format

logger = logging.getLogger(__name__)


def create_fact_trips(df: DataFrame) -> DataFrame:
    """
    Create Fact_Trips fact table from cleaned trip data.
    
    Adds derived columns and selects final schema for the fact table.
    
    Args:
        df: Cleaned trip DataFrame with parsed timestamps and trip_duration_min
        
    Returns:
        Fact_Trips DataFrame with columns:
            - ride_id (PK)
            - rideable_type
            - started_at (timestamp)
            - ended_at (timestamp)
            - start_station_id (FK)
            - start_station_name
            - end_station_id (FK)
            - end_station_name
            - member_casual
            - trip_duration_min
            - trip_month
            - start_date_id (FK)
    """
    logger.info("Creating Fact_Trips fact table...")
    
    # Add derived columns
    fact_trips = (df
                 .withColumn("trip_date", to_date(col("started_at_ts")))
                 .withColumn("trip_month", date_format(col("trip_date"), "yyyy-MM"))
                 .withColumn("start_date_id", date_format(col("trip_date"), "yyyyMMdd").cast("int"))
    )
    
    # Select final schema
    fact_trips = fact_trips.select(
        col("ride_id"),
        col("rideable_type"),
        col("started_at_ts").alias("started_at"),
        col("ended_at_ts").alias("ended_at"),
        col("start_station_id"),
        col("start_station_name"),
        col("end_station_id"),
        col("end_station_name"),
        col("member_casual"),
        col("trip_duration_min"),
        col("trip_month"),
        col("start_date_id")
    )
    
    trip_count = fact_trips.count()
    logger.info(f"Created Fact_Trips with {trip_count:,} trip records")
    
    return fact_trips
