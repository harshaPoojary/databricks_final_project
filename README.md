Grocery Delivery Data Engineering Capstone Project

End-to-End Data Engineering Pipeline using Databricks, PySpark, Delta Lake, dbt and Medallion Architecture

1. Project Overview

This project implements an end-to-end data engineering pipeline for a grocery delivery business. The pipeline processes grocery order data through multiple layers of data transformation, cleansing, validation, incremental processing, historical tracking, dimensional modeling, and business analytics.

The project uses the Medallion Architecture consisting of Bronze, Silver, and Gold layers, with dbt integrated for transformation, incremental processing, and snapshot-based historical tracking.

The pipeline supports both:

Initial batch data processing

Incremental data processing

The objective is to build a reliable, scalable, and automated data pipeline that transforms raw operational data into analytics-ready datasets.

2. Business Problem

A grocery delivery company generates order data from its operational systems. The data contains information about:

Customers

Grocery orders

Product categories

Delivery locations

Order amounts

Delivery and fulfillment statuses

Order dates

The business requires a centralized analytics platform to:

Track sales performance

Analyze customer purchasing behavior

Monitor city-wise business performance

Analyze product category performance

Monitor delivery fulfillment

Track historical changes in operational data

Support incremental updates without reprocessing the complete dataset

3. Project Objectives

The main objectives of this project are:

Build an end-to-end data engineering pipeline.

Implement Bronze, Silver, and Gold layers.

Ingest initial and incremental datasets.

Perform data quality checks.

Handle null values, duplicates, invalid records, and blank values.

Implement incremental data processing.

Merge new and updated records.

Implement historical data tracking using dbt snapshots.

Create dimension and fact tables.

Build business KPI tables.

Automate pipeline execution using Databricks Jobs.

Validate data across pipeline layers.

4. Technology Stack

Technology

Purpose

Databricks

Data engineering platform

Apache Spark

Distributed data processing

PySpark

Data transformation and processing

Delta Lake

Reliable storage and table management

SQL

Data analysis and transformations

dbt

Data transformation, incremental models and snapshots

Git

Version control

Databricks Volumes

Source file storage

Medallion Architecture

Data organization

Databricks Jobs

Pipeline orchestration

5. Architecture

The project follows the Medallion Architecture.

                 SOURCE DATA
                      |
          Initial Batch / Batch 2
                      |
             Databricks Volume
                      |
                      ▼
               BRONZE LAYER
          Raw Data Ingestion
          Source Data Preservation
          Audit Metadata
          Data Quality Checks
                      |
                      ▼
                SILVER LAYER
          Data Cleansing
          Standardization
          Null Handling
          Duplicate Handling
          Invalid Record Handling
          Data Transformation
                      |
                      ▼
                  DBT LAYER
              Staging Models
                      |
                      ▼
             Intermediate Model
          Incremental MERGE Processing
          New Records + Updated Records
                      |
                      ▼
              DBT SNAPSHOT
          Historical Data Tracking
          SCD Type 2 Behavior
                      |
                      ▼
                GOLD LAYER
          Dimension Tables
          Fact Table
          Business KPI Tables
                      |
                      ▼
              BUSINESS ANALYTICS
          Sales
          Customers
          Cities
          Categories
          Fulfillment
          Monthly Performance

6. Data Flow

The pipeline processes data in the following sequence:

Initial Batch Processing

The first batch of source data is processed through the pipeline to establish the initial dataset.

Initial Source Data
        ↓
Bronze
        ↓
Silver
        ↓
dbt Staging
        ↓
dbt Intermediate
        ↓
dbt Snapshot
        ↓
Gold

Incremental Batch Processing

The second batch contains:

New records

Existing records

Updated records

The incremental pipeline processes only the incoming batch and merges the new and updated records into the existing dataset.

Batch 2 Source Data
        ↓
Bronze
        ↓
Silver
        ↓
dbt Staging
        ↓
dbt Intermediate MERGE
        ↓
dbt Snapshot
        ↓
Gold Refresh

7. Source Data

The project uses grocery delivery order datasets containing transactional and customer information.

Example Data Attributes

Column

Description

order_id

Unique order identifier

customer_id

Customer identifier

customer_name

Customer name

city

Customer/order city

category

Grocery category

order_date

Date of order

quantity

Quantity purchased

price

Product price

total_amount

Total order value

delivery_status

Order delivery status

The source data is provided in CSV format and stored in Databricks Volumes.

8. Bronze Layer

Purpose

The Bronze layer stores raw ingested source data with minimal transformation.

Responsibilities

Source data ingestion

Preserve original source records

Add ingestion metadata

Identify duplicate records

Identify null and invalid records

Maintain data traceability

Separate bad records where required

Processing

Source files are ingested into Bronze tables.

The Bronze layer includes:

Raw source records

Ingestion metadata

Data quality information

Rejected or bad records

Data Quality Checks

The following checks are performed:

Null value identification

Duplicate identification

Blank value identification

Invalid record identification

Schema validation

9. Silver Layer

Purpose

The Silver layer contains cleaned, standardized, and transformed data.

Transformations

Handle null values

Handle blank values

Remove or manage duplicate records

Correct data types

Validate date columns

Standardize text columns

Handle invalid records

Apply business rules

Prepare data for downstream transformations

Data Quality

The Silver layer is designed to contain clean and reliable records suitable for further analytical processing.

10. Incremental Processing

Incremental processing allows the pipeline to process new incoming data without reprocessing the entire dataset.

Batch 1

The initial dataset establishes the baseline records.

Batch 2

The second dataset contains new and changed records.

The incremental processing logic identifies:

New records

Existing records

Updated records

Incremental Processing Flow

Incoming Batch
      ↓
Bronze Ingestion
      ↓
Silver Transformation
      ↓
dbt Staging
      ↓
Intermediate MERGE
      ↓
Target Dataset Updated

Expected Behavior

Record Type

Processing Behavior

New record

Insert into target

Existing unchanged record

Avoid unnecessary duplication

Updated record

Update existing target record

Duplicate record

Handle according to deduplication logic

Invalid record

Reject or handle according to data quality rules

The incremental pipeline is designed to support reruns without creating duplicate records.

11. dbt Implementation

dbt is used for structured transformation and incremental data processing.

dbt Models

Staging Model

The staging model prepares cleaned Silver data for downstream transformations.

Model:

stg_grocery_orders_incremental

Responsibilities:

Read Silver data

Standardize column structure

Prepare data for intermediate processing

Support incremental pipeline execution

Intermediate Model

Model:

int_grocery_orders_merged

Responsibilities:

Process incremental records

Merge new records

Update existing records

Maintain the latest record state

The intermediate model serves as the main processed dataset for downstream analytical processing.

12. Historical Data Tracking – dbt Snapshot

dbt snapshots are used to track historical changes in records.

Snapshot:

snap_grocery_orders

The snapshot maintains historical versions of records when tracked data changes.

Historical Tracking

The snapshot supports:

Current records

Historical records

Change tracking

Record validity periods

Snapshot Metadata

Column

Purpose

dbt_valid_from

Start of record validity

dbt_valid_to

End of record validity

dbt_updated_at

Update timestamp, depending on configuration

dbt_scd_id

Snapshot version identifier

A current record generally has a null dbt_valid_to value, while expired historical records contain an end timestamp.

This enables historical analysis of changes in the source data.

13. Gold Layer

The Gold layer contains analytics-ready datasets organized using dimensional modeling.

The project follows a Star Schema approach.

Dimension Tables

dim_customer

Contains customer-related attributes.

Example attributes:

Customer key

Customer ID

Customer name

Customer-related information

dim_city

Contains city and geographical attributes.

Example attributes:

City key

City name

dim_category

Contains grocery category attributes.

Example attributes:

Category key

Category name

dim_date

Contains calendar attributes used for time-based analytics.

Example attributes:

Date key

Date

Day

Month

Month name

Quarter

Year

Fact Table

fact_orders

The fact table stores transactional order information and foreign keys connecting to dimension tables.

Example attributes:

Order ID

Customer key

City key

Category key

Date key

Quantity

Sales amount

Star Schema

                  DIM_CUSTOMER
                       |
                       |
DIM_CITY ------- FACT_ORDERS ------- DIM_CATEGORY
                       |
                       |
                    DIM_DATE

14. Business KPI Tables

The Gold layer includes business KPI tables used for reporting and analysis.

1. Sales by Category

Table:

kpi_sales_by_category

Purpose:

Analyze sales performance across grocery categories.

Business questions:

Which category generates the highest revenue?

What is the total sales amount by category?

Which categories have the highest order volume?

2. Sales by City

Table:

kpi_sales_by_city

Purpose:

Analyze geographical sales performance.

Business questions:

Which city generates the highest sales?

What is the sales distribution across cities?

Which cities have the highest order volume?

3. Fulfillment Analysis

Table:

kpi_fulfilment

Purpose:

Analyze order fulfillment and delivery performance.

Business questions:

How many orders are delivered?

How many orders are pending?

How many orders are cancelled?

What is the fulfillment performance?

4. Monthly Sales

Table:

kpi_monthly_sales

Purpose:

Analyze sales trends over time.

Business questions:

What is monthly revenue?

Which month generates the highest revenue?

How does monthly sales performance change over time?

15. Databricks Jobs Orchestration

The pipeline is organized into Databricks Jobs to automate execution.

Job 1 – Initial Pipeline

Job 1 processes the initial batch of data.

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
dbt Snapshot
        ↓
Gold Refresh

Job 2 – Incremental Pipeline

Job 2 processes the incremental batch.

Task ID

Task Name

Purpose

B2T01

Batch 2 Source Ingestion

Load incremental source data

B2T02

Batch 2 Bronze

Bronze processing

B2T03

Batch 2 Silver

Silver transformations

B2T04

dbt Staging

Execute staging model

B2T05

dbt Intermediate Merge

Merge new and updated records

B2T06

dbt Snapshot

Capture historical changes

B2T07

Gold Refresh

Refresh analytical tables

B2T08

Validation

Validate pipeline output

Job 2 Dependency Flow

B2T01
  ↓
B2T02
  ↓
B2T03
  ↓
B2T04
  ↓
B2T05
  ↓
B2T06
  ↓
B2T07
  ↓
B2T08

Each task is configured to run after the previous task succeeds.

16. Pipeline Validation

Pipeline validation ensures that data is correctly processed across different layers.

Validation Checks

Verify record counts

Validate Silver data

Validate Intermediate data

Validate Snapshot records

Validate Gold Fact records

Check duplicate order IDs

Validate current and historical snapshot records

Verify KPI table availability

Validate incremental record processing

Example Validation Metrics

Layer

Validation

Bronze

Source records ingested

Silver

Cleaned records

Intermediate

Current processed records

Snapshot

Current and historical versions

Gold Fact

Analytical transactions

KPI Tables

Business aggregation output

17. Data Quality Framework

Data quality checks are implemented throughout the pipeline.

Checks

Null value checks

Duplicate record checks

Blank string checks

Invalid date checks

Invalid data type checks

Business rule validation

Record count reconciliation

Primary key uniqueness checks

Data Quality Processing

Source Data
     ↓
Data Quality Checks
     ↓
Valid Records
     ↓
Silver Transformation

Invalid Records
     ↓
Bad Records / Rejection Handling

18. Incremental Data Processing Benefits

The incremental architecture provides the following benefits:

Reduces unnecessary data processing

Improves pipeline efficiency

Avoids full dataset reprocessing

Supports new record ingestion

Supports existing record updates

Maintains historical data

Enables scalable data processing

19. Project Folder Structure

Example project structure:

databricks_final_project/
│
├── dbt_project.yml
│
├── models/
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
│   ├── 01_source_ingestion
│   ├── 02_bronze
│   ├── 03_silver
│   ├── 04_gold
│   └── incremental_notebooks/
│
├── README.md
│
└── .gitignore

20. Databricks Catalog Structure

The project uses the catalog:

grocery_delivery_project

Bronze Schema

grocery_delivery_project.bronze

Contains:

Source tables

Bronze tables

Bad records

Duplicate-related data

Silver Schema

grocery_delivery_project.silver

Contains:

Cleaned and transformed datasets

dbt Development Schema

grocery_delivery_project.dbt_dev

Contains:

Staging models

Intermediate models

Snapshot Schema

grocery_delivery_project.snapshot

Contains:

dbt snapshot tables

Historical record versions

Gold Schema

grocery_delivery_project.gold

Contains:

Dimension tables

Fact tables

KPI tables

21. Expected Outcomes

The completed pipeline is expected to provide:

Automated initial data processing

Automated incremental data processing

Data quality handling

Reliable Bronze and Silver datasets

Incremental record merging

Historical change tracking

Dimensional data modeling

Business KPI generation

Pipeline orchestration

Validation and reconciliation

22. Challenges Addressed

This project addresses common data engineering challenges:

Handling dirty source data

Managing duplicates

Handling missing and blank values

Validating source records

Processing incremental datasets

Updating existing records

Avoiding duplicate inserts

Maintaining historical changes

Designing fact and dimension tables

Automating multi-stage pipeline execution

23. Future Enhancements

Possible future enhancements include:

Advanced data quality monitoring

Automated pipeline alerting

Retry mechanisms

Pipeline performance optimization

Partitioning strategies

Data lineage documentation

dbt documentation generation

Automated dbt testing

CI/CD integration

Dashboard development using Power BI

Real-time streaming ingestion

Additional business analytics

24. Conclusion

This project demonstrates the implementation of an end-to-end data engineering solution using Databricks, PySpark, Delta Lake, dbt, and the Medallion Architecture.

The pipeline transforms raw grocery delivery data into analytics-ready datasets through data ingestion, cleansing, incremental processing, historical tracking, dimensional modeling, and business KPI generation.

By integrating incremental processing and pipeline orchestration, the project provides a foundation for scalable, reliable, and maintainable data engineering workflows.

Author

Harsha Poojary

Data Engineering | Databricks | PySpark | SQL | dbt | Delta Lake

Project Status

Initial batch pipeline

Bronze layer

Silver layer

dbt staging model

dbt intermediate model

dbt snapshot configuration

Gold dimensions and fact table

Business KPI tables

Incremental pipeline notebooks

Job 2 orchestration configuration

Job 2 end-to-end execution

Final pipeline validation

Final documentation and project presentation
