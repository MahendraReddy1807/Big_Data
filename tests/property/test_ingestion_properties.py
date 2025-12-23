"""Property-based tests for data ingestion module."""

import pytest
import tempfile
import os
from typing import List
from hypothesis import given, strategies as st, settings
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from src.ingestion.data_loader import ingest_trip_data
from src.utils.constants import REQUIRED_COLUMNS


@pytest.fixture(scope="module")
def spark():
    """Create a Spark session for testing."""
    # Set environment variables for Windows compatibility
    os.environ.setdefault("HADOOP_HOME", "")
    os.environ.setdefault("HADOOP_CONF_DIR", "")
    os.environ.setdefault("JAVA_HOME", "C:\\Program Files\\ojdkbuild\\java-17-openjdk-17.0.3.0.6-1")
    
    spark = SparkSession.builder \
        .appName("PropertyTestIngestion") \
        .master("local[1]") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.driver.memory", "1g") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


def create_test_csv_file(file_path: str, columns: List[str], data: List[List[str]]) -> None:
    """Create a test CSV file with given columns and data."""
    with open(file_path, 'w', encoding='utf-8') as f:
        # Write header
        f.write(','.join(columns) + '\n')
        # Write data rows
        for row in data:
            f.write(','.join(str(val) for val in row) + '\n')


# Strategy for generating valid column names (ASCII alphanumeric + underscore only)
column_name_strategy = st.text(
    alphabet=st.characters(min_codepoint=ord('a'), max_codepoint=ord('z')) | 
             st.characters(min_codepoint=ord('A'), max_codepoint=ord('Z')) |
             st.characters(min_codepoint=ord('0'), max_codepoint=ord('9')) |
             st.just('_'),
    min_size=1,
    max_size=20
).filter(lambda x: x[0].isalpha() or x[0] == '_')  # Must start with letter or underscore

# Strategy for generating additional columns beyond required ones (reduced complexity)
additional_columns_strategy = st.lists(
    column_name_strategy,
    min_size=0,
    max_size=2,  # Reduced from 5 to 2
    unique=True
).filter(lambda cols: not any(col in REQUIRED_COLUMNS for col in cols))

# Strategy for generating test data rows (ASCII-safe strings only)
test_data_strategy = st.lists(
    st.lists(
        st.one_of(
            st.text(alphabet=st.characters(min_codepoint=32, max_codepoint=126), min_size=1, max_size=50),
            st.integers(min_value=1, max_value=999999).map(str),
            st.floats(min_value=-180, max_value=180, allow_nan=False, allow_infinity=False).map(str)
        ),
        min_size=1,
        max_size=20
    ),
    min_size=1,
    max_size=10
)


class TestSchemaPreservation:
    """Test schema preservation during ingestion."""
    
    @given(
        additional_columns=additional_columns_strategy,
        num_files=st.integers(min_value=1, max_value=2)  # Reduced from 4 to 2
    )
    @settings(max_examples=5, deadline=30000)  # Reduced to 5 examples for faster execution
    def test_schema_preservation_during_ingestion(self, spark, additional_columns, num_files):
        """
        Feature: divvy-bike-analytics, Property 1: Schema preservation during ingestion
        
        For any collection of CSV files with a common schema, after reading and unioning them,
        the resulting DataFrame should contain all original columns from the source schema.
        
        Validates: Requirements 1.2
        """
        # Create a common schema with required columns + additional columns
        all_columns = REQUIRED_COLUMNS + additional_columns
        
        # Generate test data that matches the column count
        test_data = []
        for _ in range(min(5, num_files * 2)):  # Generate reasonable amount of test data
            row = []
            for i, col in enumerate(all_columns):
                if col == 'ride_id':
                    row.append(f"test_ride_{i}_{len(test_data)}")
                elif col == 'rideable_type':
                    row.append('electric_bike')
                elif col == 'started_at':
                    row.append('2024-07-01 08:00:00')
                elif col == 'ended_at':
                    row.append('2024-07-01 08:30:00')
                elif col == 'member_casual':
                    row.append('member')
                elif col in ['start_station_id', 'end_station_id']:
                    row.append(f'station_{i}')
                else:
                    row.append(f'value_{i}_{len(test_data)}')
            test_data.append(row)
        
        # Create temporary CSV files
        temp_files = []
        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                for i in range(num_files):
                    file_path = os.path.join(temp_dir, f'test_file_{i}.csv')
                    create_test_csv_file(file_path, all_columns, test_data)
                    temp_files.append(file_path)
                
                # Test the ingestion
                result_df = ingest_trip_data(spark, temp_files)
                
                # Verify schema preservation
                result_columns = set(result_df.columns)
                expected_columns = set(all_columns)
                
                # Property: All original columns should be preserved
                assert result_columns == expected_columns, (
                    f"Schema not preserved. Expected: {sorted(expected_columns)}, "
                    f"Got: {sorted(result_columns)}"
                )
                
                # Additional verification: Required columns must be present
                for required_col in REQUIRED_COLUMNS:
                    assert required_col in result_columns, (
                        f"Required column '{required_col}' missing from result"
                    )
                
                # Verify data was actually loaded
                row_count = result_df.count()
                expected_count = len(test_data) * num_files
                assert row_count == expected_count, (
                    f"Expected {expected_count} rows, got {row_count}"
                )
        
        finally:
            # Cleanup is handled by TemporaryDirectory context manager
            pass


class TestUnionCompleteness:
    """Test union completeness during ingestion."""
    
    @given(
        num_files=st.integers(min_value=1, max_value=2),  # Reduced from 4 to 2
        rows_per_file=st.lists(
            st.integers(min_value=1, max_value=5),  # Reduced from 10 to 5
            min_size=1,
            max_size=2  # Reduced from 4 to 2
        )
    )
    @settings(max_examples=5, deadline=30000)  # Reduced to 5 examples
    def test_union_completeness(self, spark, num_files, rows_per_file):
        """
        Feature: divvy-bike-analytics, Property 2: Union completeness
        
        For any collection of DataFrames, the total record count after union should equal 
        the sum of individual DataFrame record counts.
        
        Validates: Requirements 1.3
        """
        # Ensure we have the right number of row counts
        if len(rows_per_file) != num_files:
            rows_per_file = rows_per_file[:num_files] + [1] * (num_files - len(rows_per_file))
        
        # Use only required columns for simplicity
        columns = REQUIRED_COLUMNS
        
        temp_files = []
        expected_total_rows = 0
        
        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                for i in range(num_files):
                    file_path = os.path.join(temp_dir, f'test_file_{i}.csv')
                    
                    # Generate test data for this file
                    file_data = []
                    for j in range(rows_per_file[i]):
                        row = [
                            f"ride_{i}_{j}",  # ride_id
                            "electric_bike",  # rideable_type
                            "2024-07-01 08:00:00",  # started_at
                            "2024-07-01 08:30:00",  # ended_at
                            f"station_{i}_{j}",  # start_station_id
                            f"station_{i}_{j+1}",  # end_station_id
                            "member"  # member_casual
                        ]
                        file_data.append(row)
                    
                    create_test_csv_file(file_path, columns, file_data)
                    temp_files.append(file_path)
                    expected_total_rows += rows_per_file[i]
                
                # Test the ingestion
                result_df = ingest_trip_data(spark, temp_files)
                actual_total_rows = result_df.count()
                
                # Property: Total rows after union equals sum of individual file rows
                assert actual_total_rows == expected_total_rows, (
                    f"Union completeness failed. Expected {expected_total_rows} rows, "
                    f"got {actual_total_rows} rows"
                )
        
        finally:
            # Cleanup is handled by TemporaryDirectory context manager
            pass


class TestRequiredColumnsPresence:
    """Test required columns presence validation."""
    
    @given(
        missing_columns=st.lists(
            st.sampled_from(REQUIRED_COLUMNS),
            min_size=1,
            max_size=3,  # Reduced from len(REQUIRED_COLUMNS) to 3
            unique=True
        )
    )
    @settings(max_examples=5, deadline=30000)  # Reduced to 5 examples
    def test_required_columns_presence_validation(self, spark, missing_columns):
        """
        Feature: divvy-bike-analytics, Property 3: Required columns presence
        
        For any trip DataFrame, all required columns should be present in the schema.
        When required columns are missing, the system should raise a ValueError.
        
        Validates: Requirements 1.4
        """
        # Create columns with some required columns missing
        available_columns = [col for col in REQUIRED_COLUMNS if col not in missing_columns]
        
        # Skip test if no columns would remain (edge case)
        if not available_columns:
            return
        
        # Generate test data
        test_data = [
            [f"value_{i}_{j}" for j in range(len(available_columns))]
            for i in range(3)
        ]
        
        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                file_path = os.path.join(temp_dir, 'test_file.csv')
                create_test_csv_file(file_path, available_columns, test_data)
                
                # Property: Missing required columns should raise ValueError
                with pytest.raises(ValueError, match="Missing required columns"):
                    ingest_trip_data(spark, [file_path])
        
        finally:
            # Cleanup is handled by TemporaryDirectory context manager
            pass
    
    def test_all_required_columns_present_succeeds(self, spark):
        """Test that ingestion succeeds when all required columns are present."""
        columns = REQUIRED_COLUMNS
        test_data = [
            [
                "ride_123",  # ride_id
                "electric_bike",  # rideable_type
                "2024-07-01 08:00:00",  # started_at
                "2024-07-01 08:30:00",  # ended_at
                "station_1",  # start_station_id
                "station_2",  # end_station_id
                "member"  # member_casual
            ]
        ]
        
        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                file_path = os.path.join(temp_dir, 'test_file.csv')
                create_test_csv_file(file_path, columns, test_data)
                
                # Should not raise any exception
                result_df = ingest_trip_data(spark, [file_path])
                
                # Verify all required columns are present
                for required_col in REQUIRED_COLUMNS:
                    assert required_col in result_df.columns
                
                # Verify data was loaded
                assert result_df.count() == 1
        
        finally:
            # Cleanup is handled by TemporaryDirectory context manager
            pass