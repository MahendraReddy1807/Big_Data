# Configuration constants for Divvy Bike Analytics

# Data quality constants
GARBAGE_VALUES = ["", " ", "NA", "N/A", "NULL", "null"]

# Validation constants
MAX_TRIP_DURATION_HOURS = 24
MAX_TRIP_DURATION_MINUTES = MAX_TRIP_DURATION_HOURS * 60

# Required columns in source data
REQUIRED_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_id",
    "end_station_id",
    "member_casual"
]

# Analytics constants
TOP_N_ROUTES = 5

# Spark configuration
SPARK_CONFIG = {
    "spark.sql.shuffle.partitions": "200",
    "spark.executor.memory": "4g",
    "spark.driver.memory": "2g",
    "spark.sql.adaptive.enabled": "true",
    # Windows-specific configurations
    "spark.hadoop.fs.defaultFS": "file:///",
    "spark.sql.warehouse.dir": "file:///tmp/spark-warehouse",
    "spark.driver.host": "localhost"
}
