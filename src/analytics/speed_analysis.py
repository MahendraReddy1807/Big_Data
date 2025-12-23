"""Speed analysis module for determining fastest rideable types."""

import logging
from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, avg, count, rank

logger = logging.getLogger(__name__)


def analyze_fastest_rideable_type(fact_trips: DataFrame) -> DataFrame:
    """
    Determine the fastest rideable_type for each station pair.
    
    Fastest is defined as the rideable_type with the minimum average
    trip duration for a given (start_station_id, end_station_id) combination.
    
    Args:
        fact_trips: Fact_Trips DataFrame
        
    Returns:
        DataFrame with columns:
            - start_station_id
            - end_station_id
            - rideable_type (fastest)
            - avg_duration_min
            - trip_count
            - duration_rank (1 = fastest)
    """
    logger.info("Analyzing fastest rideable type per station pair...")
    
    # Group by station pair and rideable type, calculate average duration
    pair_type_stats = (fact_trips
                      .groupBy("start_station_id", "end_station_id", "rideable_type")
                      .agg(
                          avg("trip_duration_min").alias("avg_duration_min"),
                          count("*").alias("trip_count")
                      )
    )

    
    # Rank rideable types by average duration (ascending) within each station pair
    window_spec = Window.partitionBy("start_station_id", "end_station_id").orderBy(col("avg_duration_min").asc())
    
    pair_type_rank = pair_type_stats.withColumn("duration_rank", rank().over(window_spec))
    
    # Filter to fastest (rank = 1) for each station pair
    fastest_type_per_pair = (pair_type_rank
                            .filter(col("duration_rank") == 1)
                            .orderBy("start_station_id", "end_station_id")
    )
    
    result_count = fastest_type_per_pair.count()
    logger.info(f"Identified fastest rideable type for {result_count:,} station pairs")
    
    return fastest_type_per_pair


def display_fastest_rideable_report(df: DataFrame, limit: int = 20) -> None:
    """
    Display the fastest rideable type report and save to CSV.
    
    Args:
        df: Fastest rideable type DataFrame
        limit: Number of rows to display
    """
    print("\n" + "="*80)
    print("FASTEST RIDEABLE TYPE PER STATION PAIR")
    print("="*80)
    
    # Save to CSV file first (using Python CSV writer for Windows compatibility)
    try:
        import os
        import csv
        os.makedirs("output", exist_ok=True)
        
        # Collect data to Python and write with standard CSV writer
        data = df.select("start_station_id", "end_station_id", "rideable_type", "avg_duration_min", "trip_count").collect()
        with open("output/fastest_rideable_type_report.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            # Write header
            writer.writerow(["start_station_id", "end_station_id", "rideable_type", "avg_duration_min", "trip_count"])
            # Write data
            for row in data:
                writer.writerow([row.start_station_id, row.end_station_id, row.rideable_type, row.avg_duration_min, row.trip_count])
        
        print("✓ Fastest rideable type report saved to: output/fastest_rideable_type_report.csv")
    except Exception as e:
        print(f"⚠️  Warning: Could not save fastest rideable type report to file: {e}")
    
    # Try to display results
    try:
        print(f"Showing top {limit} results (ordered by station pair):\n")
        df.select(
            "start_station_id",
            "end_station_id",
            "rideable_type",
            "avg_duration_min",
            "trip_count"
        ).show(limit, truncate=False)
    except Exception as e:
        print(f"⚠️  Could not display results table (large dataset): {e}")
        try:
            total_pairs = df.count()
            print(f"Analysis completed for {total_pairs:,} station pairs (results saved to file)")
        except Exception:
            print("Analysis completed (results saved to file)")
    
    print("="*80 + "\n")
