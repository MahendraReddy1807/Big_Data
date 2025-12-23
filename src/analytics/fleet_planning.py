"""Fleet planning module for identifying busiest station pairs."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, sum as spark_sum

from ..utils.constants import TOP_N_ROUTES

logger = logging.getLogger(__name__)


def identify_busiest_station_pairs(fact_trips: DataFrame, top_n: int = TOP_N_ROUTES) -> DataFrame:
    """
    Identify the top N busiest station pairs by total usage duration.
    
    Results are segmented by member_casual to show member vs casual usage patterns.
    
    Args:
        fact_trips: Fact_Trips DataFrame
        top_n: Number of top routes to return (default: 5)
        
    Returns:
        DataFrame with columns:
            - start_station_id
            - end_station_id
            - member_casual
            - trip_count
            - total_hours
            - total_hours_all (for ranking)
        Ordered by total_hours_all descending, then member_casual
    """
    logger.info(f"Identifying top {top_n} busiest station pairs...")
    
    # Group by station pair and member_casual
    station_pair_usage = (fact_trips
                         .groupBy("start_station_id", "end_station_id", "member_casual")
                         .agg(
                             count("*").alias("trip_count"),
                             (spark_sum("trip_duration_min") / 60.0).alias("total_hours")
                         )
    )

    
    # Aggregate total hours across member types for ranking
    station_pair_total = (station_pair_usage
                         .groupBy("start_station_id", "end_station_id")
                         .agg(spark_sum("total_hours").alias("total_hours_all"))
    )
    
    # Get top N busiest pairs
    top_n_pairs = station_pair_total.orderBy(col("total_hours_all").desc()).limit(top_n)
    
    # Join back to show member vs casual split
    top_n_detail = (top_n_pairs.alias("t")
                   .join(
                       station_pair_usage.alias("u"),
                       on=["start_station_id", "end_station_id"],
                       how="inner"
                   )
                   .select(
                       col("t.start_station_id"),
                       col("t.end_station_id"),
                       col("u.member_casual"),
                       col("u.trip_count"),
                       col("u.total_hours"),
                       col("t.total_hours_all")
                   )
                   .orderBy(col("total_hours_all").desc(), col("member_casual"))
    )
    
    logger.info(f"Identified top {top_n} busiest station pairs")
    
    return top_n_detail


def display_fleet_planning_report(df: DataFrame) -> None:
    """
    Display the fleet planning report and save to CSV.
    
    Args:
        df: Fleet planning DataFrame
    """
    print("\n" + "="*80)
    print("FLEET PLANNING: TOP BUSIEST STATION PAIRS")
    print("="*80)
    
    # Save to CSV file first (using Python CSV writer for Windows compatibility)
    try:
        import os
        import csv
        os.makedirs("output", exist_ok=True)
        
        # Collect data to Python and write with standard CSV writer
        data = df.collect()
        with open("output/fleet_planning_report.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            # Write header
            writer.writerow(["start_station_id", "end_station_id", "member_casual", "trip_count", "total_hours", "total_hours_all"])
            # Write data
            for row in data:
                writer.writerow([row.start_station_id, row.end_station_id, row.member_casual, row.trip_count, row.total_hours, row.total_hours_all])
        
        print("✓ Fleet planning report saved to: output/fleet_planning_report.csv")
    except Exception as e:
        print(f"⚠️  Warning: Could not save fleet planning report to file: {e}")
    
    # Try to display results
    try:
        print("Top routes by total usage duration (hours), segmented by user type:\n")
        df.show(truncate=False)
    except Exception as e:
        print(f"⚠️  Could not display results table (large dataset): {e}")
        try:
            total_routes = df.count()
            print(f"Analysis completed for {total_routes} route segments (results saved to file)")
        except Exception:
            print("Analysis completed (results saved to file)")
    
    print("="*80 + "\n")
