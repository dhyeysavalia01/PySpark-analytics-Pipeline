# PySpark Retail Sales Analytics Pipeline

A retail sales analytics project built using **Apache PySpark** to process, transform, and analyze large-scale retail transaction data. The pipeline demonstrates distributed data processing, data validation, DataFrame transformations, joins, aggregations, window functions, and Parquet storage.

## Architecture

![architecture](arc.png)


## Project Structure

```text
pyspark_fundamentals/
│
├── data/
│   ├── sales.csv
│   └── customers.csv
│
├── output/
│   ├── enriched_sales/
│   ├── category_summary/
│   ├── membership_revenue/
│   ├── customer_order_counts/
│   ├── customer_spending/
│   ├── city_revenue/
│   └── best_category_per_city/
│
├── requirements.txt
├── pyspark_practice.py
├── analytics.ipynb
└── README.md
```

## Tech Stack

- **Python** – Programming language
- **Apache PySpark** – Distributed data processing
- **Pandas** – Data inspection and analysis where needed
- **Parquet** – Columnar data storage
- **Java 17** – Java runtime for Spark
- **Git & GitHub** – Version control

## Dataset Overview

The project uses two CSV datasets.

### 1. Sales Dataset

Contains retail transaction information.

| Column | Description |
|---|---|
| order_id | Unique order identifier |
| customer_id | Customer identifier |
| product | Product name |
| category | Product category |
| quantity | Units purchased |
| price | Price per unit |
| order_date | Transaction date |

### 2. Customers Dataset

Contains customer master information.

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| customer_name | Customer name |
| city | Customer location |
| membership | Membership category |

## Pipeline Workflow

1. **Data Ingestion:** Load sales and customer CSV files into Spark DataFrames using explicitly defined schemas.
2. **Data Validation:** Check null values, duplicate identifiers, and unmatched customer records.
3. **Data Cleaning:** Filter invalid transactions and convert order dates into date format.
4. **Data Transformation:** Calculate transaction revenue using quantity multiplied by price.
5. **Data Integration:** Join sales transactions with customer information using `customer_id`.
6. **Business Analytics:** Perform aggregations, grouping, sorting, and window-based analysis.
7. **Data Storage:** Save processed datasets and analytical results in Parquet format.

## Business Questions

The pipeline addresses the following business questions:

1. Which membership category contributes the most revenue?
2. Which customers have placed the highest number of orders?
3. What is the average spending per customer?
4. Which city generates the highest revenue?
5. Which product category performs best in each city?

Additional category-level revenue analysis is also performed.

## Key PySpark Concepts Implemented

- SparkSession initialization
- Explicit StructType and StructField schemas
- CSV ingestion
- DataFrame transformations and actions
- Filtering and conditional operations
- Null and duplicate validation
- Inner joins and left anti joins
- GroupBy and aggregation functions
- Sorting and ranking
- Window functions with `row_number()`
- Parquet read and write operations
- Data consistency verification

## Installation & Execution

### Prerequisites

- Python 3.9+
- Java 17
- Apache PySpark

### 1. Clone the repository

```bash
git clone https://github.com/dhyeysavalia01/PySpark-analytics-Pipeline
cd PySpark-analytics-Pipeline
```

### 2. Create a virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install dependencies

```bash
pip install pyspark
```

### 4. Configure Java

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
```

### 5. Execute the pipeline

Ensure both CSV files are inside the `data/` directory.

```bash
python pyspark_practice.py
```

Processed datasets and analytical outputs will be generated inside the `output/` directory.

## Output

The pipeline generates the following analytical datasets:

| Output | Description |
|---|---|
| enriched_sales | Integrated sales and customer data |
| category_summary | Category-level sales performance |
| membership_revenue | Revenue by membership category |
| customer_order_counts | Customer order frequency |
| customer_spending | Customer spending analysis |
| city_revenue | City-level revenue performance |
| best_category_per_city | Top-performing category in each city |

All outputs are stored in Parquet format for efficient analytical access.

## Learning Outcomes

- Practical experience with PySpark DataFrames.
- Understanding large-scale CSV data ingestion.
- Implementing data quality and validation checks.
- Performing distributed transformations and aggregations.
- Integrating datasets through joins.
- Applying window functions for analytical ranking.
- Persisting structured analytical data using Parquet.
