"""Main pipeline orchestration for Divvy Bike Analytics."""

import sys
import logging
from pathlib import Path

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

# Import modules
from src.utils.spark_session import get_spark_session
from src.utils.constants import GARBAGE_VALUES
from src.utils.performance import cache_dataframe, unpersist_dataframe
from src.ingestion.data_loader import ingest_trip_data
from src.quality.fill_rate import calculate_fill_rates, display_fill_rate_report
from src.cleaning.data_cleaner import clean_trip_data, display_cleanliness_metrics
from src.modeling.dimension_builder import create_dim_station, create_dim_date
from src.modeling.fact_builder import create_fact_trips
from src.modeling.integrity_validator import validate_all_referential_integrity
from src.analytics.speed_analysis import analyze_fastest_rideable_type, display_fastest_rideable_report
from src.analytics.usage_ranking import rank_rideable_type_usage, display_usage_ranking_report
from src.analytics.fleet_planning import identify_busiest_station_pairs, display_fleet_planning_report


def main(file_paths):
    """
    Execute the complete Divvy Bike Analytics pipeline.
    
    Pipeline stages:
    1. Data Ingestion
    2. Quality Assessment (Fill Rate)
    3. Data Cleaning
    4. Dimensional Modeling
    5. Referential Integrity Validation
    6. Analytics Reports Generation
    
    Args:
        file_paths: List of CSV file paths to process
    """
    logger.info("="*80)
    logger.info("DIVVY BIKE ANALYTICS PIPELINE")
    logger.info("="*80)

    
    try:
        # Initialize Spark session
        spark = get_spark_session()
        logger.info("Spark session initialized successfully\n")
        
        # Stage 1: Data Ingestion
        logger.info("\n" + "="*80)
        logger.info("STAGE 1: DATA INGESTION")
        logger.info("="*80)
        raw_df = ingest_trip_data(spark, file_paths)
        
        # Stage 2: Quality Assessment
        logger.info("\n" + "="*80)
        logger.info("STAGE 2: QUALITY ASSESSMENT")
        logger.info("="*80)
        fill_rate_df = calculate_fill_rates(spark, raw_df, GARBAGE_VALUES)
        display_fill_rate_report(fill_rate_df)
        
        # Stage 3: Data Cleaning
        logger.info("\n" + "="*80)
        logger.info("STAGE 3: DATA CLEANING")
        logger.info("="*80)
        cleaned_df, cleanliness_metrics = clean_trip_data(raw_df, GARBAGE_VALUES)
        display_cleanliness_metrics(cleanliness_metrics)
        
        # Cache cleaned data for reuse
        cleaned_df = cache_dataframe(cleaned_df, "Cleaned DataFrame")
        
        # Stage 4: Dimensional Modeling
        logger.info("\n" + "="*80)
        logger.info("STAGE 4: DIMENSIONAL MODELING")
        logger.info("="*80)
        
        dim_station = create_dim_station(cleaned_df)
        dim_date = create_dim_date(cleaned_df)
        fact_trips = create_fact_trips(cleaned_df)
        
        # Save dimensional data to Parquet files
        try:
            logger.info("Saving dimensional data to Parquet files...")
            dim_station.coalesce(1).write.mode("overwrite").parquet("output/dim_station")
            dim_date.coalesce(1).write.mode("overwrite").parquet("output/dim_date")
            fact_trips.write.mode("overwrite").partitionBy("trip_month").parquet("output/fact_trips")
            logger.info("✓ Dimensional data saved to output/ directory")
        except Exception as e:
            logger.warning(f"⚠️  Could not save dimensional data: {e}")
        
        # Cache fact table for analytics
        fact_trips = cache_dataframe(fact_trips, "Fact_Trips")
        
        # Stage 5: Referential Integrity Validation
        logger.info("\n" + "="*80)
        logger.info("STAGE 5: REFERENTIAL INTEGRITY VALIDATION")
        logger.info("="*80)
        integrity_valid = validate_all_referential_integrity(fact_trips, dim_station, dim_date)
        
        if not integrity_valid:
            logger.error("Referential integrity validation failed. Stopping pipeline.")
            return

        
        # Stage 6: Analytics Reports
        logger.info("\n" + "="*80)
        logger.info("STAGE 6: ANALYTICS REPORTS")
        logger.info("="*80)
        
        # Report 1: Fastest Rideable Type per Station Pair
        logger.info("\nGenerating Report 1: Fastest Rideable Type Analysis...")
        fastest_type_df = analyze_fastest_rideable_type(fact_trips)
        display_fastest_rideable_report(fastest_type_df)
        
        # Report 2: Rideable Type Usage Ranking
        logger.info("\nGenerating Report 2: Rideable Type Usage Ranking...")
        usage_ranking_df = rank_rideable_type_usage(fact_trips)
        display_usage_ranking_report(usage_ranking_df)
        
        # Report 3: Fleet Planning (Busiest Station Pairs)
        logger.info("\nGenerating Report 3: Fleet Planning Analysis...")
        fleet_planning_df = identify_busiest_station_pairs(fact_trips)
        display_fleet_planning_report(fleet_planning_df)
        
        # Cleanup: Unpersist cached DataFrames
        logger.info("\n" + "="*80)
        logger.info("CLEANUP")
        logger.info("="*80)
        unpersist_dataframe(cleaned_df, "Cleaned DataFrame")
        unpersist_dataframe(fact_trips, "Fact_Trips")
        
        # Pipeline complete
        logger.info("\n" + "="*80)
        logger.info("✓ PIPELINE COMPLETED SUCCESSFULLY")
        logger.info("="*80)
        
        # Display output summary
        logger.info("\n📁 OUTPUT FILES CREATED:")
        logger.info("  📊 Reports (CSV format):")
        logger.info("    - output/fill_rate_report/")
        logger.info("    - output/fastest_rideable_type_report/")
        logger.info("    - output/usage_ranking_report/")
        logger.info("    - output/fleet_planning_report/")
        logger.info("  📈 Metrics:")
        logger.info("    - output/cleanliness_metrics.txt")
        logger.info("  🗃️  Processed Data (Parquet format):")
        logger.info("    - output/dim_station/")
        logger.info("    - output/dim_date/")
        logger.info("    - output/fact_trips/ (partitioned by trip_month)")
        logger.info("="*80)
        
    except Exception as e:
        logger.error(f"\n✗ Pipeline failed with error: {str(e)}", exc_info=True)
        raise
    finally:
        # Stop Spark session
        if 'spark' in locals():
            spark.stop()
            logger.info("Spark session stopped")


if __name__ == "__main__":
    if len(sys.argv) < 5:
        print("Usage: python -m src.main <file1.csv> <file2.csv> <file3.csv> <file4.csv>")
        print("\nExample:")
        print("  python -m src.main data/202301.csv data/202302.csv data/202303.csv data/202304.csv")
        sys.exit(1)
    
    file_paths = sys.argv[1:]
    
    # Validate file paths
    for path in file_paths:
        if not Path(path).exists():
            print(f"Error: File not found: {path}")
            sys.exit(1)
    
    main(file_paths)
