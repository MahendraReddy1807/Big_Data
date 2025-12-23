# Entity-Relationship Diagram

## Divvy Bike Analytics Data Model

This document describes the dimensional data model for the Divvy Bike Analytics system.

## Diagram

```mermaid
erDiagram
    Fact_Trips ||--o{ Dim_Station : "start_station_id"
    Fact_Trips ||--o{ Dim_Station : "end_station_id"
    Fact_Trips ||--o{ Dim_Date : "start_date_id"
    
    Fact_Trips {
        string ride_id PK
        string rideable_type
        timestamp started_at
        timestamp ended_at
        string start_station_id FK
        string start_station_name
        string end_station_id FK
        string end_station_name
        string member_casual
        double trip_duration_min
        string trip_month
        int start_date_id FK
    }
    
    Dim_Station {
        string station_id PK
        string station_name
    }
    
    Dim_Date {
        int date_id PK
        date date
        int year
        int month
        int day
        int day_of_week
        string month_name
    }
```

## Table Descriptions

### Fact_Trips (Fact Table)

**Grain**: One row per completed bike trip

**Columns**:
- `ride_id` (PK): Unique identifier for each trip
- `rideable_type`: Type of bike (electric_bike, classic_bike, docked_bike)
- `started_at`: Trip start timestamp
- `ended_at`: Trip end timestamp
- `start_station_id` (FK): Foreign key to Dim_Station
- `start_station_name`: Human-readable start station name
- `end_station_id` (FK): Foreign key to Dim_Station
- `end_station_name`: Human-readable end station name
- `member_casual`: User type (member or casual)
- `trip_duration_min`: Calculated trip duration in minutes
- `trip_month`: Month identifier (YYYY-MM format)
- `start_date_id` (FK): Foreign key to Dim_Date

### Dim_Station (Dimension Table)

**Grain**: One row per unique station

**Columns**:
- `station_id` (PK): Unique station identifier
- `station_name`: Human-readable station name

**Population**: Union of all unique start and end stations from trip data

### Dim_Date (Dimension Table)

**Grain**: One row per calendar date

**Columns**:
- `date_id` (PK): Surrogate key in yyyyMMdd format
- `date`: Calendar date
- `year`: Year (e.g., 2023)
- `month`: Month number (1-12)
- `day`: Day of month (1-31)
- `day_of_week`: Day of week (1-7, Monday=1)
- `month_name`: Month name (e.g., "January")

**Population**: All unique dates from trip start timestamps

## Relationships

1. **Fact_Trips → Dim_Station (start_station_id)**
   - Many-to-one relationship
   - Each trip has one starting station
   - Each station can be the start of many trips

2. **Fact_Trips → Dim_Station (end_station_id)**
   - Many-to-one relationship
   - Each trip has one ending station
   - Each station can be the end of many trips

3. **Fact_Trips → Dim_Date (start_date_id)**
   - Many-to-one relationship
   - Each trip starts on one date
   - Each date can have many trips

## Design Rationale

This star schema design provides:
- **Query Performance**: Simplified joins for analytical queries
- **Data Integrity**: Referential integrity through foreign keys
- **Flexibility**: Easy to add new dimensions or facts
- **Scalability**: Efficient for large datasets in PySpark
