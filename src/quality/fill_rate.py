"""Data quality assessment module for calculating fill rates."""

import logging
from typing import List
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

logger = logging.getLogger(__name__)


def calculate_fill_rates(spark: SparkSession, df: DataFrame, garbage_values: List[str]) -> DataFrame:
    """
    Calculate fill rate for each column in the DataFrame.
    
    Fill rate is the percentage of rows with valid (non-null, non-garbage) values.
    For string columns, both null and garbage values are considered invalid.
    For non-string columns, only null values are considered invalid.
    
    Args:
        spark: SparkSession instance
        df: Input DataFrame to analyze
        garbage_values: List of string values considered invalid (e.g., "", "NA", "NULL")
        
    Returns:
        DataFrame with columns:
            - column_name: Name of the column
            - data_type: Data type of the column
            - total_rows: Total number of rows
            - good_rows: Number of rows with valid values
            - fill_rate_pct: Percentage of valid values (0-100)
    """
    logger.info("Calculating fill rates for all columns...")
    
    total_count = df.count()
    logger.info(f"Total records: {total_count:,}")
    
    if total_count == 0:
        logger.warning("DataFrame is empty, returning empty fill rate report")
        return spark.createDataFrame([], schema="column_name STRING, data_type STRING, total_rows LONG, good_rows LONG, fill_rate_pct DOUBLE")
    
    report_rows = []
    
    for col_name, col_type in df.dtypes:
        c = col(col_name)
        
        # Define condition for "good" values based on column type
        if col_type == "string":
            # For strings: not null AND not in garbage values
            good_cond = c.isNotNull() & (~c.isin(garbage_values))
        else:
            # For non-strings: just not null
            good_cond = c.isNotNull()
        
        # Count good values
        good_count = df.filter(good_cond).count()
        
        # Calculate fill rate percentage
        fill_rate = (good_count / total_count) * 100 if total_count > 0 else 0.0
        
        report_rows.append({
            "column_name": col_name,
            "data_type": col_type,
            "total_rows": total_count,
            "good_rows": good_count,
            "fill_rate_pct": round(fill_rate, 2)
        })
        
        logger.debug(f"  {col_name} ({col_type}): {fill_rate:.2f}% fill rate ({good_count:,}/{total_count:,})")
    
    # Create DataFrame from results
    fill_rate_df = spark.createDataFrame(report_rows)
    
    logger.info(f"Fill rate analysis complete for {len(report_rows)} columns")
    
    return fill_rate_df


def display_fill_rate_report(fill_rate_df: DataFrame) -> None:
    """
    Display the fill rate report in a readable format and save to CSV.
    
    Args:
        fill_rate_df: Fill rate report DataFrame
    """
    print("\n" + "="*80)
    print("FILL RATE REPORT")
    print("="*80)
    
    # Save to CSV file first (using Python CSV writer for Windows compatibility)
    try:
        import os
        import csv
        os.makedirs("output", exist_ok=True)
        
        # Collect data to Python and write with standard CSV writer
        data = fill_rate_df.collect()
        with open("output/fill_rate_report.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            # Write header
            writer.writerow(["column_name", "data_type", "total_rows", "good_rows", "fill_rate_pct"])
            # Write data
            for row in data:
                writer.writerow([row.column_name, row.data_type, row.total_rows, row.good_rows, row.fill_rate_pct])
        
        print("✓ Fill rate report saved to: output/fill_rate_report.csv")
    except Exception as e:
        print(f"⚠️  Warning: Could not save fill rate report to file: {e}")
    
    # Try to display a limited view (safer for large datasets)
    try:
        print("\nFill Rate Summary (showing first 20 columns):")
        fill_rate_df.show(20, truncate=False)
    except Exception as e:
        print(f"⚠️  Could not display fill rate table (large dataset): {e}")
        # Fallback: just show basic stats
        try:
            total_cols = fill_rate_df.count()
            print(f"Total columns analyzed: {total_cols}")
        except Exception:
            print("Fill rate analysis completed (results saved to file)")
    
    # Show summary statistics
    try:
        low_fill_rate_cols = fill_rate_df.filter(col("fill_rate_pct") < 90.0)
        low_count = low_fill_rate_cols.count()
        
        if low_count > 0:
            print(f"\n⚠️  Warning: {low_count} column(s) have fill rate below 90%:")
            try:
                low_fill_rate_cols.select("column_name", "fill_rate_pct").show(truncate=False)
            except Exception:
                print("(Details saved in output file)")
        else:
            print("\n✓ All columns have fill rate >= 90%")
    except Exception as e:
        print(f"⚠️  Could not calculate summary statistics: {e}")
    
    print("="*80 + "\n")
