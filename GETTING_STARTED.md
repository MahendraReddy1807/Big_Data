# Getting Started with Divvy Bike Analytics

This guide will help you set up and run the Divvy Bike Analytics project.

## Prerequisites

- Python 3.8 or higher
- Java 8 or 11 (required for PySpark)
- At least 8GB RAM recommended

## Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

This will install:
- `pyspark` - Apache Spark for Python
- `pytest` - Testing framework
- `hypothesis` - Property-based testing library

## Step 2: Download Divvy Data

### Option A: From Kaggle (Recommended)

1. Go to: https://www.kaggle.com/datasets/dmnorth/divvytripsdata
2. Download any 4 months of CSV files
3. Place them in the `data/` directory

### Option B: From Divvy Official Site

1. Go to: https://divvybikes.com/system-data
2. Download 4 months of trip data
3. Extract CSV files to the `data/` directory

### Expected File Format

Your CSV files should have these columns:
- `ride_id`
- `rideable_type`
- `started_at`
- `ended_at`
- `start_station_name`
- `start_station_id`
- `end_station_name`
- `end_station_id`
- `member_casual`

## Step 3: Verify Java Installation

PySpark requires Java. Check your installation:

```bash
java -version
```

If Java is not installed:
- **Windows**: Download from https://adoptium.net/
- **Mac**: `brew install openjdk@11`
- **Linux**: `sudo apt-get install openjdk-11-jdk`

## Step 4: Create Data Directory

```bash
mkdir -p data
```

## Step 5: Run the Pipeline

Once you have 4 CSV files in the `data/` directory, run:

```bash
python -m src.main \
    data/202301-divvy-tripdata.csv \
    data/202302-divvy-tripdata.csv \
    data/202303-divvy-tripdata.csv \
    data/202304-divvy-tripdata.csv
```

**Note**: Replace the file names with your actual CSV file names.

## Step 6: Review Output

The pipeline will display:

1. **Fill Rate Report** - Data quality metrics
2. **Cleanliness Metrics** - Records before/after cleaning
3. **Fastest Rideable Type** - Speed analysis per route
4. **Usage Ranking** - Bike type popularity
5. **Fleet Planning** - Busiest routes for resource allocation

## Troubleshooting

### Issue: "Java not found"

**Solution**: Install Java 8 or 11 and ensure it's in your PATH.

```bash
# Check Java
java -version

# Set JAVA_HOME (if needed)
export JAVA_HOME=/path/to/java
```

### Issue: "File not found"

**Solution**: Verify your CSV files are in the correct location:

```bash
ls -la data/
```

### Issue: "Memory error"

**Solution**: Reduce Spark memory in `src/utils/constants.py`:

```python
SPARK_CONFIG = {
    "spark.executor.memory": "2g",  # Reduce from 4g
    "spark.driver.memory": "1g",    # Reduce from 2g
}
```

### Issue: "Column not found"

**Solution**: Your CSV schema might be different. Check the actual columns:

```python
# Add this to see your schema
raw_df.printSchema()
```

Then update `REQUIRED_COLUMNS` in `src/utils/constants.py` if needed.

## Testing (Optional)

Run tests (if you implement them):

```bash
# All tests
pytest tests/

# Unit tests only
pytest tests/unit/

# Property tests only
pytest tests/property/
```

## Performance Tips

### For Small Datasets (< 1M records)

Reduce shuffle partitions in `src/utils/constants.py`:

```python
SPARK_CONFIG = {
    "spark.sql.shuffle.partitions": "50",  # Reduce from 200
}
```

### For Large Datasets (> 10M records)

Increase memory and partitions:

```python
SPARK_CONFIG = {
    "spark.sql.shuffle.partitions": "400",
    "spark.executor.memory": "8g",
    "spark.driver.memory": "4g",
}
```

## Sample Data Structure

If you want to test with sample data, your CSV should look like:

```csv
ride_id,rideable_type,started_at,ended_at,start_station_name,start_station_id,end_station_name,end_station_id,member_casual
ABC123,electric_bike,2023-01-01 08:00:00,2023-01-01 08:15:00,Station A,101,Station B,102,member
DEF456,classic_bike,2023-01-01 09:00:00,2023-01-01 09:20:00,Station B,102,Station C,103,casual
```

## Next Steps

1. ✅ Run the pipeline with your data
2. ✅ Review the generated reports
3. ✅ Customize analytics in `src/analytics/`
4. ✅ Add visualizations (optional)
5. ✅ Implement property tests (optional)

## Quick Reference

### Project Structure
```
src/
├── ingestion/      # Data loading
├── quality/        # Fill rate analysis
├── cleaning/       # Data cleaning
├── modeling/       # Fact/Dim tables
├── analytics/      # Business reports
└── utils/          # Configuration
```

### Key Files
- `src/main.py` - Main pipeline
- `src/utils/constants.py` - Configuration
- `requirements.txt` - Dependencies
- `README.md` - Full documentation

## Support

- Check `docs/` for detailed documentation
- Review `.kiro/specs/divvy-bike-analytics/` for requirements and design
- Examine code comments in each module

---

**Ready to start?** Download your data and run the pipeline! 🚀
