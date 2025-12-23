# Divvy Bike Analytics

A PySpark-based data analytics system for analyzing Divvy bike-sharing trip data.

## Project Overview

This project processes bike-sharing trip data to provide:
- Data quality assessment (fill rate analysis)
- Comprehensive data cleaning and validation
- Dimensional data modeling
- Operational analytics reports

## Project Structure

```
divvy-bike-analytics/
├── src/
│   ├── ingestion/       # Data loading and schema validation
│   ├── quality/         # Fill rate and quality assessment
│   ├── cleaning/        # Data cleaning and validation
│   ├── modeling/        # Dimensional modeling (Fact/Dim tables)
│   ├── analytics/       # Business analytics reports
│   └── utils/           # Configuration and utilities
├── tests/
│   ├── unit/           # Unit tests
│   └── property/       # Property-based tests
├── data/               # Input CSV files (not tracked)
├── output/             # Generated reports (not tracked)
└── docs/               # Documentation and diagrams

```

## Requirements

- Python 3.8+
- Apache Spark 3.3+
- PySpark
- pytest (for testing)
- hypothesis (for property-based testing)

## Installation

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Place your 4 months of Divvy CSV files in the `data/` directory

## Usage

### Running the Pipeline

Run the complete analytics pipeline with 4 months of CSV data:

```bash
python -m src.main \
    data/202407-divvy-tripdata.csv \
    data/202408-divvy-tripdata.csv \
    data/202409-divvy-tripdata.csv \
    data/202410-divvy-tripdata.csv
```

### Expected Output

The pipeline generates both console output and saves files to the `output/` directory:

#### Console Output
All reports are displayed in real-time during pipeline execution.

#### File Output
- **📊 Reports (CSV format)**:
  - `output/fastest_rideable_type_report.csv` - Fastest bike type per station pair with average duration and trip count
  - `output/usage_ranking_report.csv` - Rideable type popularity ranking by member category
  - `output/fleet_planning_report.csv` - Top 10 busiest station pairs for resource allocation

- **📈 Metrics**:
  - `output/cleanliness_metrics.txt` - Data quality summary showing records retained after cleaning

- **🗃️ Processed Data (Parquet format)**:
  - `output/dim_station/` - Station dimension table
  - `output/dim_date/` - Date dimension table  
  - `output/fact_trips/` - Fact table (partitioned by trip_month)

#### Report Details

1. **Fastest Rideable Type Report** (`fastest_rideable_type_report.csv`)
   - Columns: `start_station_id`, `end_station_id`, `rideable_type`, `avg_duration_min`, `trip_count`
   - Shows the fastest bike type for each station pair based on average trip duration
   - Includes trip count for statistical significance

2. **Usage Ranking Report** (`usage_ranking_report.csv`)
   - Columns: `member_casual`, `rideable_type`, `ride_count`, `ride_rank`
   - Shows rideable type popularity ranking by member category (casual vs member)
   - Ranked by ride count within each member category

3. **Fleet Planning Report** (`fleet_planning_report.csv`)
   - Columns: `start_station_id`, `end_station_id`, `member_casual`, `trip_count`, `total_hours`, `total_hours_all`
   - Shows top 10 busiest station pairs for resource allocation
   - Includes total usage hours by member type and overall totals

4. **Data Cleanliness Metrics** (`cleanliness_metrics.txt`)
   - Shows source row count, cleaned row count, removed row count
   - Displays data cleanliness percentage (records retained after cleaning)
   - Example: 70.30% cleanliness means 70.30% of records passed validation

### Example Output

```
================================================================================
FILL RATE REPORT
================================================================================
+------------------+---------+----------+---------+-------------+
|column_name       |data_type|total_rows|good_rows|fill_rate_pct|
+------------------+---------+----------+---------+-------------+
|ride_id           |string   |2942158   |2942158  |100.0        |
|rideable_type     |string   |2942158   |2942158  |100.0        |
|started_at        |string   |2942158   |2942158  |100.0        |
|ended_at          |string   |2942158   |2942158  |100.0        |
|start_station_id  |string   |2942158   |2068420  |70.30        |
|end_station_id    |string   |2942158   |2068420  |70.30        |
|member_casual     |string   |2942158   |2942158  |100.0        |
+------------------+---------+----------+---------+-------------+

================================================================================
DATA CLEANLINESS METRICS
================================================================================
Source row count        : 2,942,158
Cleaned row count       : 2,068,420
Removed row count       : 873,738
Data cleanliness percent: 70.30%
================================================================================

Sample CSV Output Files:
- fastest_rideable_type_report.csv: 141,490 rows of station pair analysis
- usage_ranking_report.csv: 6 rows showing rideable type rankings
- fleet_planning_report.csv: 10 rows of top busiest station pairs
```

## Features

### Common Steps (All Teams)
- ✅ Data model with Fact and Dimension tables
- ✅ Fill rate report for all columns
- ✅ Data cleaning (nulls, garbage values, invalid types)
- ✅ Logical validation (timestamp ordering, duration bounds)
- ✅ Data cleanliness percentage calculation
- ✅ Industry requirement: Fleet planning analysis
- ✅ Performance optimization (caching, column pruning)
- ✅ 100% PySpark implementation

### Team 7 & 30 Analytics
- ✅ Fastest rideable type per station pair
- ✅ Rideable type usage ranking by member category

## Testing

Run all tests:
```bash
pytest tests/
```

Run only unit tests:
```bash
pytest tests/unit/
```

Run only property-based tests:
```bash
pytest tests/property/
```

## Performance Optimizations

- DataFrame caching for reused data
- Column pruning to reduce memory footprint
- Built-in PySpark functions (no Python UDFs)
- Partitioned output for efficient storage
- Adaptive query execution enabled

## License

Educational project for data engineering coursework.
