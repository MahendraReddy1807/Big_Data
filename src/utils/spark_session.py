"""Spark session initialization with optimized configuration."""

import os
from pyspark.sql import SparkSession
from .constants import SPARK_CONFIG


def get_spark_session(app_name="DivvyBikeAnalytics"):
    """
    Create and configure a Spark session with optimized settings.
    
    Args:
        app_name: Name for the Spark application
        
    Returns:
        Configured SparkSession instance
    """
    # Set environment variables for Windows compatibility
    os.environ.setdefault("HADOOP_HOME", "")
    os.environ.setdefault("HADOOP_CONF_DIR", "")
    os.environ.setdefault("JAVA_HOME", "C:\\Program Files\\ojdkbuild\\java-17-openjdk-17.0.3.0.6-1")
    
    builder = SparkSession.builder.appName(app_name)
    
    # Use local mode with single thread to avoid Python worker issues
    builder = builder.master("local[1]")
    
    # Apply configuration settings
    for key, value in SPARK_CONFIG.items():
        builder = builder.config(key, value)
    
    # Additional Windows-specific configurations
    builder = builder.config("spark.sql.execution.arrow.pyspark.enabled", "false")
    builder = builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    builder = builder.config("spark.sql.shuffle.partitions", "1")
    
    spark = builder.getOrCreate()
    
    # Set log level to reduce noise
    spark.sparkContext.setLogLevel("WARN")
    
    return spark
