# BioVanguard – Therapeutics Commercial Analytics Data Warehouse

**A Databricks SQL-Based Data Engineering Project for Life Sciences Commercial Analytics**

## 1. Project Overview

BioVanguard is a life sciences commercial analytics data warehouse developed using Databricks SQL. The project focuses on organizing pharmaceutical commercial sales data into a structured dimensional data model to support business analysis and reporting across an oncology product portfolio.

The solution integrates data from multiple CSV source files, transforms them into structured dimension and fact tables, and maintains historical changes in sales representative territory assignments using Slowly Changing Dimension Type 2 (SCD Type 2).

## 2. Business Problem

Pharmaceutical commercial data is often maintained across multiple separate datasets. This makes it difficult to:

- Analyze daily product sales consistently.
- Track healthcare professional (HCP) and healthcare organization (HCO) information.
- Maintain historical sales representative and territory assignments.
- Compare commercial performance over time.
- Generate reliable business reports from integrated data.

BioVanguard addresses these challenges through a centralized dimensional data warehouse.

## 3. Project Objectives

- Build a structured commercial data warehouse using Databricks.
- Implement a staging layer for CSV source data.
- Develop dimension and fact tables using a star schema.
- Implement SCD Type 2 for historical sales representative changes.
- Support initial and incremental fact data loading.
- Perform data quality and validation checks.
- Generate SQL-based commercial analytics reports.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Databricks SQL | Data warehouse development |
| SQL | Data transformation and analytics |
| CSV | Source data |
| Delta Tables | Structured data storage |
| Star Schema | Dimensional data modelling |
| SCD Type 2 | Historical data tracking |

## 5. Data Warehouse Architecture

The project follows a structured data engineering workflow:

1. **Source Layer:** CSV files containing commercial data.
2. **Staging Layer:** Loads and prepares source data for processing.
3. **Dimension Layer:** Creates descriptive business entities.
4. **Fact Layer:** Stores daily commercial sales metrics.
5. **Analytics Layer:** Provides SQL-based reports for business analysis.

## 6. Data Model

The warehouse follows a Star Schema consisting of five dimension tables and one fact table.

### Dimension Tables

- **Dim_Date:** Date-related information.
- **Dim_HCP:** Healthcare Professional details.
- **Dim_HCO:** Healthcare Organization details.
- **Dim_Product:** Pharmaceutical product information.
- **Dim_Sales_Rep:** Sales representative information, including historical territory assignments.

### Fact Table

- **Fact_Daily_Commercial_Sales:** Stores daily commercial sales transactions and associated measures.

## 7. Key Implementations

### Data Loading
- CSV source data ingestion.
- Staging table creation.
- Initial dimension and fact loading.
- Incremental data loading.

### Slowly Changing Dimension Type 2
Implemented SCD Type 2 for the sales representative dimension to preserve historical changes.

This approach maintains previous records and creates new versions when relevant sales representative attributes change.

### Sales Calculations

The fact table includes commercial sales calculations:

- **Gross Sales:** Units × Wholesale Acquisition Cost (WAC)
- **Rebate Amount:** Gross Sales × Rebate Percentage
- **Net Sales:** Gross Sales − Rebate Amount

### Data Validation
- Record count validation.
- Data integrity checks.
- Dimension and fact relationship validation.
- SCD Type 2 historical record validation.
- Incremental load and rerun validation.

## 8. Analytics and Reporting

SQL analytics reports are designed to support:

- Daily commercial sales analysis.
- Product performance analysis.
- Sales representative analysis.
- Historical territory assignment analysis.
- Commercial revenue and rebate analysis.

## 9. Project Outcome

BioVanguard demonstrates the implementation of a pharmaceutical commercial data warehouse using Databricks SQL.

The project brings together structured source data, dimensional modelling, historical data management, incremental loading and SQL-based analytics into a centralized solution.

## 10. Future Enhancements

- Automated ETL pipeline scheduling.
- Expanded commercial data integrations.
- Advanced business intelligence dashboards.
- Enhanced territory and channel performance analytics.

## 11. Author

**Nithiyaa Dharshini Murugan**

Life Sciences | Data Engineering | Databricks | SQL

---

*BioVanguard – Building a structured foundation for pharmaceutical commercial intelligence.*