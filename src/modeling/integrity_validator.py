"""Referential integrity validation for dimensional model."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col

logger = logging.getLogger(__name__)


def validate_station_referential_integrity(fact_trips: DataFrame, dim_station: DataFrame) -> bool:
    """
    Validate that all station foreign keys in Fact_Trips exist in Dim_Station.
    
    Args:
        fact_trips: Fact_Trips DataFrame
        dim_station: Dim_Station DataFrame
        
    Returns:
        True if all foreign keys are valid, False otherwise
    """
    logger.info("Validating station referential integrity...")
    
    # Get unique station IDs from dimension
    valid_station_ids = set(row.station_id for row in dim_station.select("station_id").collect())
    
    # Check start_station_id
    invalid_start = fact_trips.filter(~col("start_station_id").isin(valid_station_ids))
    invalid_start_count = invalid_start.count()
    
    # Check end_station_id
    invalid_end = fact_trips.filter(~col("end_station_id").isin(valid_station_ids))
    invalid_end_count = invalid_end.count()
    
    if invalid_start_count > 0:
        logger.error(f"Found {invalid_start_count:,} trips with invalid start_station_id")
        return False
    
    if invalid_end_count > 0:
        logger.error(f"Found {invalid_end_count:,} trips with invalid end_station_id")
        return False
    
    logger.info("✓ Station referential integrity validated successfully")
    return True


def validate_date_referential_integrity(fact_trips: DataFrame, dim_date: DataFrame) -> bool:
    """
    Validate that all date foreign keys in Fact_Trips exist in Dim_Date.
    
    Args:
        fact_trips: Fact_Trips DataFrame
        dim_date: Dim_Date DataFrame
        
    Returns:
        True if all foreign keys are valid, False otherwise
    """
    logger.info("Validating date referential integrity...")
    
    # Get unique date IDs from dimension
    valid_date_ids = set(row.date_id for row in dim_date.select("date_id").collect())
    
    # Check start_date_id
    invalid_dates = fact_trips.filter(~col("start_date_id").isin(valid_date_ids))
    invalid_date_count = invalid_dates.count()
    
    if invalid_date_count > 0:
        logger.error(f"Found {invalid_date_count:,} trips with invalid start_date_id")
        return False
    
    logger.info("✓ Date referential integrity validated successfully")
    return True


def validate_all_referential_integrity(fact_trips: DataFrame, 
                                       dim_station: DataFrame, 
                                       dim_date: DataFrame) -> bool:
    """
    Validate all referential integrity constraints.
    
    Args:
        fact_trips: Fact_Trips DataFrame
        dim_station: Dim_Station DataFrame
        dim_date: Dim_Date DataFrame
        
    Returns:
        True if all constraints are satisfied, False otherwise
    """
    logger.info("\n" + "="*60)
    logger.info("REFERENTIAL INTEGRITY VALIDATION")
    logger.info("="*60)
    
    station_valid = validate_station_referential_integrity(fact_trips, dim_station)
    date_valid = validate_date_referential_integrity(fact_trips, dim_date)
    
    all_valid = station_valid and date_valid
    
    if all_valid:
        logger.info("\n✓ All referential integrity constraints satisfied")
    else:
        logger.error("\n✗ Referential integrity validation failed")
    
    logger.info("="*60 + "\n")
    
    return all_valid
