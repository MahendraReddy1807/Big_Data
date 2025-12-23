"""Usage ranking module for ranking rideable types by usage."""

import logging
from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, count, rank

logger = logging.getLogger(__name__)


def rank_rideable_type_usage(fact_trips: DataFrame) -> DataFrame:
    """
    Rank rideable types by number of rides within each member_casual category.
    
    Args:
        fact_trips: Fact_Trips DataFrame
        
    Returns:
        DataFrame with columns:
            - member_casual
            - rideable_type
            - ride_count
            - ride_rank (1 = most used)
        Ordered by member_casual, then ride_rank
    """
    logger.info("Ranking rideable type usage by member category...")
    
    # Group by member_casual and rideable_type, count rides
    type_usage = (fact_trips
                 .groupBy("member_casual", "rideable_type")
                 .agg(count("*").alias("ride_count"))
    )
    
    # Rank by ride count (descending) within each member_casual group
    window_spec = Window.partitionBy("member_casual").orderBy(col("ride_count").desc())
    
    ranked_types = (type_usage
                   .withColumn("ride_rank", rank().over(window_spec))
                   .orderBy("member_casual", "ride_rank")
    )
    
    result_count = ranked_types.count()
    logger.info(f"Ranked {result_count} rideable type-member combinations")
    
    return ranked_types



def display_usage_ranking_report(df: DataFrame) -> None:
    """
    Display the rideable type usage ranking report and save to CSV.
    
    Args:
        df: Usage ranking DataFrame
    """
    print("\n" + "="*80)
    print("RIDEABLE TYPE USAGE RANKING BY MEMBER CATEGORY")
    print("="*80)
    
    # Save to CSV file first (using Python CSV writer for Windows compatibility)
    try:
        import os
        import csv
        os.makedirs("output", exist_ok=True)
        
        # Collect data to Python and write with standard CSV writer
        data = df.collect()
        with open("output/usage_ranking_report.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            # Write header
            writer.writerow(["member_casual", "rideable_type", "ride_count", "ride_rank"])
            # Write data
            for row in data:
                writer.writerow([row.member_casual, row.rideable_type, row.ride_count, row.ride_rank])
        
        print("✓ Usage ranking report saved to: output/usage_ranking_report.csv")
    except Exception as e:
        print(f"⚠️  Warning: Could not save usage ranking report to file: {e}")
    
    # Try to display results
    try:
        print("Ordered by member_casual, then rank:\n")
        df.show(truncate=False)
    except Exception as e:
        print(f"⚠️  Could not display results table (large dataset): {e}")
        try:
            total_combinations = df.count()
            print(f"Analysis completed for {total_combinations} rideable type-member combinations (results saved to file)")
        except Exception:
            print("Analysis completed (results saved to file)")
    
    print("="*80 + "\n")
