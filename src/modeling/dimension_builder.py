"""Dimension table builder for creating Dim_Station and Dim_Date."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_date, date_format, year, month, dayofmonth

logger = logging.getLogger(__name__)


def create_dim_station(df: DataFrame) -> DataFrame:
    """
    Create Dim_Station dimension table from trip data.
    
    Extracts unique stations from both start and end stations,
    ensuring no duplicate station_id values.
    
    Args:
        df: Trip DataFrame with start_station_id, start_station_name,
            end_station_id, end_station_name columns
            
    Returns:
        Dim_Station DataFrame with columns:
            - station_id (PK)
            - station_name
    """
    logger.info("Creating Dim_Station dimension table...")
    
    # Extract start stations
    start_stations = (df
                     .select(
                         col("start_station_id").alias("station_id"),
                         col("start_station_name").alias("station_name")
                     )
                     .filter(col("station_id").isNotNull())
    )
    
    # Extract end stations
    end_stations = (df
                   .select(
                       col("end_station_id").alias("station_id"),
                       col("end_station_name").alias("station_name")
                   )
                   .filter(col("station_id").isNotNull())
    )
    
    # Union and deduplicate
    dim_station = (start_stations
                  .unionByName(end_stations)
                  .dropDuplicates(["station_id"])
                  .orderBy("station_id")
    )
    
    station_count = dim_station.count()
    logger.info(f"Created Dim_Station with {station_count:,} unique stations")
    
    return dim_station


def create_dim_date(df: DataFrame) -> DataFrame:
    """
    Create Dim_Date dimension table from trip data.
    
    Extracts unique dates from trip start timestamps and adds
    derived date attributes.
    
    Args:
        df: Trip DataFrame with started_at_ts timestamp column
        
    Returns:
        Dim_Date DataFrame with columns:
            - date_id (PK, format: yyyyMMdd)
            - date
            - year
            - month
            - day
            - day_of_week (1-7, Monday=1)
            - month_name
    """
    logger.info("Creating Dim_Date dimension table...")
    
    # Extract unique dates from started_at_ts
    dim_date = (df
               .select(to_date(col("started_at_ts")).alias("date"))
               .filter(col("date").isNotNull())
               .dropDuplicates()
               .withColumn("date_id", date_format(col("date"), "yyyyMMdd").cast("int"))
               .withColumn("year", year(col("date")))
               .withColumn("month", month(col("date")))
               .withColumn("day", dayofmonth(col("date")))
               .withColumn("day_of_week", date_format(col("date"), "u").cast("int"))  # 1-7, Monday=1
               .withColumn("month_name", date_format(col("date"), "MMMM"))
               .orderBy("date")
    )
    
    date_count = dim_date.count()
    logger.info(f"Created Dim_Date with {date_count:,} unique dates")
    
    return dim_date
