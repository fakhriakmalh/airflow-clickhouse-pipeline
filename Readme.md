# MySQL → Airflow → ClickHouse Data Pipeline

A comprehensive data processing pipeline that extracts sales data from MySQL, processes it using Apache Airflow, and loads daily sales metrics into ClickHouse for analytics.

## 🏗️ Architecture Overview

```
MySQL (Source) → Apache Airflow (ETL) → ClickHouse (Analytics)
```

This pipeline calculates daily sales metrics including total orders, items sold, revenue, cost, profit, and revenue per order, running every 6 hours to ensure up-to-date analytics.

## 📋 Task Requirements

As a data engineer, create a data processing pipeline using Airflow to:
- Calculate daily sales metrics from MySQL source data
- Store summarized results in ClickHouse 
- Run automated updates every 6 hours
- Ensure data accuracy and pipeline reliability

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Basic understanding of SQL and data pipelines

### 1. Environment Setup

```bash
# Clone the repository
git clone <repository-url>
cd airflow-case-2

# Start all services
docker-compose up -d

# Verify all containers are healthy
docker-compose ps
```

**Important**: Ensure all containers show "healthy" status before proceeding. This guarantees that MySQL, Airflow, and ClickHouse are properly initialized and communicating.

### 2. Database Initialization

#### MySQL Setup
```bash
# Initialize source tables and sample data
mysql < mysql_query.sql
```

The `mysql_query.sql` contains:
- DDL statements for `orders` and `order_items` tables
- Initial sample data for testing the pipeline

#### ClickHouse Setup
```bash
# Create destination table
clickhouse-client < ch_query.sql
```

The `ch_query.sql` creates the `daily_sales_stats` table with the following schema:
- `date`: Sales date
- `total_orders`: Number of orders per day
- `total_items_sold`: Total quantity of items sold
- `total_revenue`: Sum of all sales revenue
- `total_cost`: Sum of all cost prices
- `total_profit`: Revenue minus cost
- `revenue_per_order`: Average revenue per order

### 3. Airflow Configuration

#### Database Connections

Configure the following connections in Airflow UI:

**MySQL Connection:**
Please check at docker-compose file at line 112 - 122

**ClickHouse Connection:**
Please check at docker-compose file at line 133 - 155

## 🔄 Pipeline Workflow

The DAG `mysql_to_clickhouse_daily_sales_stats` executes the following steps:

### Step 1: Data Extraction
- Connects to MySQL database
- Extracts sales data from `orders` and `order_items` tables
- Saves raw data temporarily as Parquet file in `/tmp` folder

### Step 2: Data Transformation
- Joins orders and order items data
- Filters for completed orders (status-based filtering)
- Calculates daily aggregations:
  - `total_orders`: COUNT(DISTINCT order_id)
  - `total_items_sold`: SUM(quantity)
  - `total_revenue`: SUM(price * quantity)
  - `total_cost`: SUM(cost_price * quantity)
  - `total_profit`: total_revenue - total_cost
  - `revenue_per_order`: total_revenue / total_orders
- Saves transformed data as Parquet file

### Step 3: Data Loading
- Reads aggregated data from temporary Parquet file
- Inserts/Updates records in ClickHouse `daily_sales_stats` table
- Cleans up temporary files

## ⏰ Scheduling

The pipeline runs automatically every 6 hours using the cron expression:
```
0 */6 * * *
```

This ensures that sales metrics are updated throughout the day, capturing new transactions promptly.



## 📁 Project Structure

```
airflow-case/
├── dags/
│   └── mysql_to_clickhouse_daily_sales_stats.py
├── docker-compose.yml
├── mysql_query.sql
├── ch_query.sql
├── temp/                    # Temporary Parquet files
└── README.md
```

## 🔧 Monitoring & Maintenance

### DAG Monitoring
- Access Airflow UI at `http://localhost:8080`
- Monitor DAG runs, task success/failure rates
- Check logs for debugging pipeline issues

### Performance Optimization
- Parquet format used for efficient temporary storage
- Incremental processing to handle large datasets
- Connection pooling for database efficiency

### Error Handling
- Automatic retries on transient failures
- Comprehensive logging for troubleshooting
- Data validation checks at each pipeline stage

## 🚨 Troubleshooting

### Common Issues

**Container Health Checks Failing:**
```bash
# Check container logs
docker-compose logs [service-name]

# Restart specific service
docker-compose restart [service-name]
```

**Connection Errors:**
- Verify database credentials in Airflow connections
- Ensure network connectivity between containers
- Check firewall/security group settings

**Data Quality Issues:**
- Validate source data in MySQL
- Check transformation logic in DAG code
- Verify ClickHouse table schema matches expectations

## 📈 Future Enhancements

- Add data quality tests and alerts
- Implement incremental processing for large datasets
- Add more sophisticated error handling and recovery
- Include data lineage tracking
- Add monitoring dashboards for pipeline metrics

<!-- ## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request -->

<!-- ## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details. -->

---

**Note**: This pipeline demonstrates a production-ready approach to ETL processing using modern data engineering tools and best practices.