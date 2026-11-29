#  Grocery Delivery Data Engineering Project

### End-to-End Batch & Incremental Data Pipeline using Databricks, PySpark, Delta Lake, dbt and Medallion Architecture

<p align="center">

**Building a scalable data pipeline to transform raw grocery delivery data into analytics-ready datasets through data ingestion, data quality, incremental processing, historical tracking, dimensional modeling, and business analytics.**

</p>

---

##  Project Overview

This project implements an end-to-end Data Engineering pipeline for a Grocery Delivery business using **Databricks, PySpark, Delta Lake, dbt, and SQL**.

The pipeline processes data through the **Medallion Architecture (Bronze, Silver, and Gold)** and supports both initial batch processing and incremental data processing.

The initial batch is processed using Databricks and PySpark. The cleaned Silver dataset is then consumed by dbt for staging, intermediate processing, and snapshot-based historical tracking.

The incremental pipeline processes a second batch containing new and updated records, merges the changes into the existing dataset, tracks historical changes through dbt snapshots, and refreshes the Gold layer for business analytics.

###  Project Goals

- Build an end-to-end data engineering pipeline.
- Implement Bronze, Silver, and Gold architecture.
- Process initial and incremental datasets.
- Perform data quality checks and cleansing.
- Handle duplicates, null values, blanks, and invalid records.
- Implement incremental processing and merge operations.
- Maintain historical data using dbt snapshots.
- Build a dimensional data model.
- Create business KPI tables.
- Orchestrate pipeline execution using Databricks Jobs.

---

##  Architecture

The project follows the **Medallion Architecture**.

```mermaid
flowchart TD

    A[Source CSV Files] --> B[Databricks Volumes]

    B --> C[Bronze Layer]
    C --> D[Silver Layer]

    D --> E[dbt Staging Model]
    E --> F[dbt Intermediate Model]

    F --> G[dbt Snapshot]

    G --> H[Gold Layer]

    H --> I[Dimension Tables]
    H --> J[Fact Table]
    H --> K[KPI Tables]

    I --> L[Business Analytics]
    J --> L
    K --> L
```

### Architecture Components

| Layer | Technology | Purpose |
|---|---|---|
| Source | CSV | Raw source datasets |
| Storage | Databricks Volumes | Source file storage |
| Bronze | Databricks + PySpark | Raw ingestion and data quality |
| Silver | Databricks + PySpark | Data cleaning and transformation |
| Staging | dbt | Prepare Silver data for downstream processing |
| Intermediate | dbt | Incremental merge processing |
| Snapshot | dbt | Historical change tracking |
| Gold | Databricks | Analytical dimensional model |
| Orchestration | Databricks Jobs | Automated pipeline execution |

---

## ⚙️ Technology Stack

| Technology | Usage |
|---|---|
| **Databricks** | Data engineering and pipeline execution |
| **Apache Spark** | Distributed data processing |
| **PySpark** | Data transformation and cleansing |
| **SQL** | Data manipulation and analytics |
| **Delta Lake** | Reliable table storage |
| **dbt** | Staging, intermediate transformations, incremental models and snapshots |
| **Git** | Version control |
| **Databricks Volumes** | Source file storage |
| **Databricks Jobs** | Pipeline orchestration |
| **Medallion Architecture** | Data organization |

---

#  Pipeline Workflow

The project implements two major workflows:

1. **Initial Batch Processing**
2. **Incremental Batch Processing**

---

##  1. Initial Batch Processing

The initial dataset establishes the baseline data for the pipeline.

### Workflow

```text
Initial Source Dataset
        │
        ▼
Databricks Volume
        │
        ▼
Bronze Layer
        │
        ▼
Silver Layer
        │
        ▼
dbt Staging
        │
        ▼
dbt Intermediate
        │
        ▼
Initial dbt Snapshot
        │
        ▼
Gold Layer
        │
        ▼
Dimensions + Fact + KPI Tables
```

### Initial Processing Steps

#### Step 1 — Source Ingestion

Initial source CSV files are stored in Databricks Volumes and ingested using Databricks notebooks.

#### Step 2 — Bronze Layer

Raw source data is ingested into the Bronze layer.

The Bronze layer is responsible for:

- Raw data ingestion
- Source data preservation
- Data quality identification
- Duplicate identification
- Null value identification
- Blank value identification
- Invalid record identification
- Audit information where implemented

#### Step 3 — Silver Layer

The Bronze dataset is processed using PySpark to create the Silver dataset.

Silver transformations include:

- Data cleaning
- Null handling
- Blank value handling
- Duplicate handling
- Data type correction
- Date validation
- Data standardization
- Invalid record handling
- Business rule application

The Silver layer provides cleaned data for downstream processing.

#### Step 4 — dbt Staging

The Silver table is consumed by dbt.

The staging model prepares the Silver dataset for downstream transformation.

**Model:**

`stg_grocery_orders_incremental`

#### Step 5 — dbt Intermediate

The staging dataset is processed through the intermediate model.

**Model:**

`int_grocery_orders_merged`

This model acts as the processed dataset for subsequent incremental operations.

#### Step 6 — Initial dbt Snapshot

An initial dbt snapshot is created to establish the historical baseline.

**Snapshot:**

`snap_grocery_orders`

This snapshot establishes the baseline records used for future change tracking.

#### Step 7 — Gold Layer

The processed data is used to build the Gold layer.

The Gold layer contains:

- Dimension tables
- Fact table
- Business KPI tables

---

#  2. Incremental Batch Processing

The incremental pipeline processes a second dataset containing a combination of new and existing records.

The incremental dataset includes:

- New records
- Existing records
- Updated records

The objective is to process the incoming data without unnecessarily reprocessing the entire dataset.

### Incremental Workflow

```text
Batch 2 Source Dataset
        │
        ▼
Databricks Volume
        │
        ▼
Bronze Processing
        │
        ▼
Silver Processing
        │
        ▼
dbt Staging
        │
        ▼
dbt Intermediate MERGE
        │
        ▼
dbt Snapshot
        │
        ▼
Gold Refresh
        │
        ▼
Business Analytics
```

### Incremental Processing Steps

| Step | Processing | Technology |
|---|---|---|
| 1 | Batch 2 source ingestion | Databricks |
| 2 | Bronze processing | PySpark |
| 3 | Silver transformations | PySpark |
| 4 | Staging model execution | dbt |
| 5 | Incremental merge | dbt |
| 6 | Historical tracking | dbt Snapshot |
| 7 | Gold refresh | Databricks |

### Incremental Record Processing

| Record Type | Expected Processing |
|---|---|
| New record | Insert into target |
| Existing unchanged record | Avoid unnecessary duplication |
| Updated record | Update the existing target record |
| Duplicate record | Handle through duplicate management logic |
| Invalid record | Handle through data quality logic |

---

#  Bronze Layer

## Purpose

The Bronze layer stores the raw ingested source data.

It acts as the initial landing and ingestion layer of the data pipeline.

### Responsibilities

- Ingest source data
- Preserve source records
- Perform initial data quality identification
- Identify duplicate records
- Identify null values
- Identify blank values
- Identify invalid records
- Support downstream transformations

### Data Quality Checks

- Null value checks
- Duplicate checks
- Blank string checks
- Invalid record checks
- Schema validation

---

#  Silver Layer

## Purpose

The Silver layer contains cleaned and transformed data.

The Bronze data is processed using PySpark to prepare it for downstream dbt transformations.

### Transformations

- Null value handling
- Blank value handling
- Duplicate removal or management
- Data type conversion
- Date validation
- Text standardization
- Invalid data handling
- Business rule implementation
- Data cleansing

The Silver layer serves as the clean source for the dbt staging model.

---

#  dbt Transformation Layer

dbt is integrated after the Databricks Silver layer.

The dbt layer performs structured transformations, incremental merging, and historical tracking.

## 1. Staging Model

**Model:**

`stg_grocery_orders_incremental`

### Responsibilities

- Read the Silver dataset
- Prepare the data for downstream models
- Standardize the staging structure
- Support incremental processing

---

## 2. Intermediate Model

**Model:**

`int_grocery_orders_merged`

### Responsibilities

- Process staged data
- Merge incoming incremental records
- Insert new records
- Update existing records
- Maintain the current processed dataset

The intermediate model acts as the primary processed dataset for downstream transformations.

---

#  Historical Data Tracking — dbt Snapshots

**Snapshot:**

`snap_grocery_orders`

dbt snapshots are used to track changes in the dataset over time.

The initial snapshot establishes the baseline, while incremental processing allows changed records to be captured in subsequent snapshot runs.

### Snapshot Capabilities

- Historical version tracking
- Current record identification
- Change tracking
- Record validity periods
- Historical data analysis

### Snapshot Metadata

| Column | Description |
|---|---|
| `dbt_scd_id` | Snapshot version identifier |
| `dbt_valid_from` | Beginning of record validity |
| `dbt_valid_to` | End of record validity |
| `dbt_updated_at` | Update timestamp, depending on configuration |

### Historical Record Behavior

```text
Record Version 1
        │
        ▼
Original Record
dbt_valid_to = timestamp
        │
        ▼
Record Version 2
        │
        ▼
Updated Record
dbt_valid_to = NULL
```

The current version of a record is generally identified by a null `dbt_valid_to` value.

---

#  Gold Layer

The Gold layer contains analytics-ready datasets designed for business reporting and analytical queries.

The project uses a **Star Schema** dimensional model.

## Dimension Tables

### `dim_customer`

Contains customer-related information.

Example attributes:

- Customer surrogate key
- Customer ID
- Customer name
- Customer attributes

### `dim_city`

Contains geographical information.

Example attributes:

- City surrogate key
- City name

### `dim_category`

Contains grocery category information.

Example attributes:

- Category surrogate key
- Category name

### `dim_date`

Contains date-related analytical attributes.

Example attributes:

- Date key
- Date
- Day
- Month
- Month name
- Quarter
- Year

---

## Fact Table

### `fact_orders`

The fact table stores transactional information and foreign keys connecting the fact table to the dimensions.

Example attributes:

- Order ID
- Customer key
- City key
- Category key
- Date key
- Quantity
- Sales amount

---

##  Star Schema

```text
                    DIM_CUSTOMER
                         │
                         │
DIM_CITY ───────── FACT_ORDERS ───────── DIM_CATEGORY
                         │
                         │
                      DIM_DATE
```

The dimensional model supports analytical queries across customers, cities, categories, and time.

---

#  Business KPI Tables

The Gold layer contains business KPI tables for reporting and analysis.

## 1. Sales by Category

**Table:**

`kpi_sales_by_category`

### Business Questions

- Which category generates the highest revenue?
- What is the total sales amount by category?
- Which categories have the highest order volume?

---

## 2. Sales by City

**Table:**

`kpi_sales_by_city`

### Business Questions

- Which city generates the highest sales?
- What is the sales distribution across cities?
- Which cities have the highest order volume?

---

## 3. Fulfillment Analysis

**Table:**

`kpi_fulfilment`

### Business Questions

- How many orders are delivered?
- How many orders are pending?
- How many orders are cancelled?
- What is the fulfillment performance?

---

## 4. Monthly Sales

**Table:**

`kpi_monthly_sales`

### Business Questions

- What is the monthly revenue?
- Which month generates the highest revenue?
- How does sales performance change over time?

---

#  Databricks Catalog Structure

The project uses the catalog:

```text
grocery_delivery_project
```

## Bronze Schema

```text
grocery_delivery_project.bronze
```

Contains:

- Source tables
- Bronze tables
- Bad records
- Duplicate-related tables

## Silver Schema

```text
grocery_delivery_project.silver
```

Contains:

- Cleaned and transformed datasets

## dbt Development Schema

```text
grocery_delivery_project.dbt_dev
```

Contains:

- Staging models
- Intermediate models

## Snapshot Schema

```text
grocery_delivery_project.snapshot
```

Contains:

- dbt snapshot tables
- Historical record versions

## Gold Schema

```text
grocery_delivery_project.gold
```

Contains:

- Dimension tables
- Fact tables
- KPI tables

---

#  Databricks Job Orchestration

The pipeline is organized into Databricks Jobs to automate processing.

## Job 1 — Initial Pipeline

Job 1 processes the initial dataset and establishes the baseline.

```text
Initial Source Ingestion
        ↓
Bronze Processing
        ↓
Silver Processing
        ↓
dbt Staging
        ↓
dbt Intermediate
        ↓
Initial Snapshot
        ↓
Gold Refresh
```

## Job 2 — Incremental Pipeline

Job 2 processes the second batch of incoming data.

| Task ID | Task | Description |
|---|---|---|
| B2T01 | Batch 2 Source Ingestion | Load incremental source data |
| B2T02 | Batch 2 Bronze | Process source data in Bronze |
| B2T03 | Batch 2 Silver | Clean and transform incremental data |
| B2T04 | dbt Staging | Execute staging model |
| B2T05 | dbt Intermediate Merge | Merge new and updated records |
| B2T06 | dbt Snapshot | Capture historical changes |
| B2T07 | Gold Refresh | Refresh analytical tables |
| B2T08 | Validation | Planned final pipeline validation |

### Job Dependency Flow

```text
B2T01 — Source Ingestion
        ↓
B2T02 — Bronze
        ↓
B2T03 — Silver
        ↓
B2T04 — dbt Staging
        ↓
B2T05 — dbt Intermediate MERGE
        ↓
B2T06 — dbt Snapshot
        ↓
B2T07 — Gold Refresh
        ↓
B2T08 — Final Validation
```

The tasks are designed to execute sequentially, with each task dependent on the successful completion of the previous task.

---

#  Data Quality and Validation

Data quality checks are incorporated throughout the pipeline.

### Data Quality Checks

- Null value identification
- Duplicate identification
- Blank value identification
- Invalid date handling
- Data type validation
- Business rule validation
- Record count reconciliation
- Primary key uniqueness checks

### Validation Objectives

- Verify data ingestion
- Verify Silver transformations
- Verify incremental merge
- Validate record uniqueness
- Validate snapshot history
- Validate Gold fact records
- Verify KPI table generation
- Compare record counts across layers

---

#  Project Benefits

The implemented architecture provides:

- Structured data processing
- Separation of raw, cleaned, and analytical datasets
- Improved data quality
- Incremental processing
- Reduced unnecessary reprocessing
- New record insertion
- Existing record updates
- Historical data tracking
- Dimensional modeling
- Business KPI generation
- Pipeline orchestration
- Scalable data processing architecture

---

#  Project Structure

```text
databricks_final_project/
│
├── dbt_project.yml
│
├── models/
│   │
│   ├── staging/
│   │   └── stg_grocery_orders_incremental.sql
│   │
│   ├── intermediate/
│   │   └── int_grocery_orders_merged.sql
│   │
│   └── gold/
│       ├── dim_customer.sql
│       ├── dim_city.sql
│       ├── dim_category.sql
│       ├── dim_date.sql
│       └── fact_orders.sql
│
├── snapshots/
│   └── snap_grocery_orders.sql
│
├── tests/
│
├── macros/
│
├── notebooks/
│   │
│   ├── Initial_Batch/
│   │   ├── Source_Ingestion
│   │   ├── Bronze
│   │   ├── Silver
│   │   └── Gold
│   │
│   └── Incremental_Batch/
│       ├── Batch2_Source_Ingestion
│       ├── Batch2_Bronze
│       ├── Batch2_Silver
│       └── Gold_Refresh
│
├── README.md
│
└── .gitignore
```

---

#  Validation Strategy

The pipeline validation process is designed to verify the successful movement and transformation of data across the pipeline.

### Validation Areas

| Layer | Validation |
|---|---|
| Bronze | Ingestion and source record checks |
| Silver | Data quality and transformation checks |
| dbt Staging | Staging model output |
| Intermediate | Incremental merge and uniqueness |
| Snapshot | Current and historical records |
| Gold Fact | Transactional data validation |
| KPI Tables | Business aggregation validation |

---

#  Challenges Addressed

This project addresses several real-world data engineering challenges:

- Handling dirty source data
- Managing duplicate records
- Handling null and blank values
- Identifying invalid data
- Incremental data processing
- Updating existing records
- Avoiding duplicate insertions
- Maintaining historical records
- Designing dimensional models
- Orchestrating multiple pipeline tasks
- Validating data across different layers

---

#  Future Enhancements

Potential future enhancements include:

- Automated pipeline monitoring
- Failure notifications
- Retry mechanisms
- Advanced data quality framework
- dbt automated testing
- dbt documentation and lineage
- CI/CD integration
- Performance optimization
- Data partitioning
- Power BI dashboards
- Streaming data ingestion
- Additional business analytics

---

#  Conclusion

This project demonstrates a practical end-to-end Data Engineering pipeline using **Databricks, PySpark, Delta Lake, dbt, SQL, and Medallion Architecture**.

The initial batch establishes the baseline dataset through Databricks Bronze and Silver processing, followed by dbt staging, intermediate transformation, and an initial snapshot.

The incremental pipeline processes new and updated data, merges the changes into the existing dataset, tracks historical changes through dbt snapshots, and refreshes the Gold layer.

The final Gold layer provides a dimensional data model and business KPI tables for analytical reporting.

The project demonstrates key Data Engineering concepts including:

**Batch Processing • Incremental Processing • Data Quality • Delta Lake • dbt • MERGE • Historical Tracking • Dimensional Modeling • Star Schema • Pipeline Orchestration**

---

##  Author

**Harsha Poojary**

**Data Engineering | Databricks | PySpark | SQL | dbt | Delta Lake**

---





⭐ **This project was developed as a hands-on Data Engineering capstone to implement and understand real-world batch and incremental data processing workflows.**
