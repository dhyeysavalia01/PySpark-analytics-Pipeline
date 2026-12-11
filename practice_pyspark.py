from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window

# paths
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"

SALES_PATH = DATA_DIR / "sales.csv"
CUSTOMERS_PATH = DATA_DIR / "customers.csv"

if not SALES_PATH.exists():
    raise FileNotFoundError(f"Sales file not found: {SALES_PATH}")

if not CUSTOMERS_PATH.exists():
    raise FileNotFoundError(f"Customers file not found: {CUSTOMERS_PATH}")


# creating spark session
spark = SparkSession.builder.appName('retail sales analytics').master('local[*]').config('spark.shuffle.partitions','8').getOrCreate()
# master(local[*]) -> makes all CPU cores work as worker node
# .config('spark.shuffle.partitions','8') -> partitions data into 8 parts, one to each worker node

# logging
spark.sparkContext.setLogLevel('WARN')


# defining sales schema
sales_schema = StructType([
    StructField("order_id", IntegerType(), False),
    StructField("customer_id", IntegerType(), False),
    StructField("product", StringType(), False),
    StructField("category", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("price", IntegerType(), False),
    StructField("order_date", StringType(), False)
])

# customers schema
customers_schema = StructType([
    StructField("customer_id", IntegerType(), False),
    StructField("customer_name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("membership", StringType(), False)
])

# creating dataframes and reading data
sales_df = spark.read.option('header',True).schema(sales_schema).csv(str(SALES_PATH))
customers_df = spark.read.option('header',True).schema(customers_schema).csv(str(CUSTOMERS_PATH))

# proper date parsing
sales_df = sales_df.withColumn(
    "order_date",
    to_date(col("order_date"), "yyyy-MM-dd")
)

# data inspection

print("\n========== DATA OVERVIEW ==========")
print()

# see sales schema
print('1. sales schema:')
sales_df.printSchema()
# customer schema
print('\n2. customer schema:')
customers_df.printSchema()

# see records in each df
sales_Count = sales_df.count()
customers_Count = customers_df.count()
print('records in sales data:',sales_Count)
print('records in customer data:',customers_Count)

# see top 3 rows
sales_df.show(3, truncate=False) # Truncate = False, doesnt cut str at 20 characters
customers_df.show(3, truncate=False)

# data validation
print("\n========== DATA VALIDATION ==========")
def count_null_rows(df):
    null_condition = None

    for column_name in df.columns:
        condition = col(column_name).isNull()

        null_condition = (
            condition if null_condition is None
            else null_condition | condition
        )

    return df.filter(null_condition).count()

print("Sales rows containing nulls:",
      count_null_rows(sales_df))

print("Customer rows containing nulls:",
      count_null_rows(customers_df))


# duplicates managing
duplicate_order_ids = (
    sales_df.groupBy("order_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

duplicate_customer_ids = (
    customers_df.groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

print("Duplicate Order IDs:", duplicate_order_ids)
print("Duplicate Customer IDs:", duplicate_customer_ids)

# unmatched sales
unmatched_sales = (
    sales_df.select("customer_id").distinct()
    .join(
        customers_df.select("customer_id").distinct(),
        on="customer_id",
        how="left_anti"
    )
)

print(
    "Unmatched Customer IDs:",
    unmatched_sales.count()
)


# data transformation
print("\n========== DATA TRANSFORMATION ==========")

clean_sales_df = sales_df.filter((col("quantity") > 0) & (col("price") > 0) & col("order_date").isNotNull())
transformed_sales_df = (clean_sales_df.withColumn("total_amount",col("quantity") * col("price")))
print("Valid Sales Records:", clean_sales_df.count())
transformed_sales_df.show(10, truncate=False)

# sorting and filtering
print("\n========== FILTERING AND SORTING ==========")

high_value_orders = (
    transformed_sales_df
    .filter(col("total_amount") >= 10000)
    .select(
        "order_id","customer_id",
        "product","quantity",
        "price","total_amount","order_date"
    ).orderBy(desc("total_amount")))
high_value_orders.show(10, truncate=False)


# category-wise numbers of sales
print("\n========== CATEGORY SALES SUMMARY ==========")

category_summary = (
    transformed_sales_df
    .groupBy("category")
    .agg(
        count("order_id").alias("total_orders"),
        sum("quantity").alias("total_quantity_sold"),
        sum("total_amount").alias("total_revenue"),
        avg("total_amount").alias("average_order_value")
    ).orderBy(desc("total_revenue")))

category_summary.show(truncate=False)


# sales customer joine
print("\n========== SALES-CUSTOMER JOIN ==========")

enriched_sales_df = transformed_sales_df.join(
    customers_df,
    on="customer_id",
    how="inner"
)
print("Enriched Records:", enriched_sales_df.count())

enriched_sales_df.select(
    "order_id","customer_id",
    "customer_name","city","membership",
    "product","category",
    "quantity","total_amount",
    "order_date"
).show(10, truncate=False)


# QnA: Which membership category contributes the most revenue?
print("\n========== REVENUE BY MEMBERSHIP ==========")

membership_revenue = (
    enriched_sales_df
    .groupBy("membership")
    .agg(
        sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders")
    ).orderBy(desc("total_revenue")))
membership_revenue.show(truncate=False)

# QnA: Which customers have placed the highest number of orders?
print("\n========== TOP CUSTOMERS BY ORDERS ==========")

customer_order_counts = (
    enriched_sales_df
    .groupBy(
        "customer_id","customer_name",
        "city","membership"
    ).agg(
        count("order_id").alias("total_orders"),
        sum("total_amount").alias("total_spending")
    ).orderBy(
        desc("total_orders"),
        desc("total_spending")))

customer_order_counts.show(10, truncate=False)


# QnA: What is the average spending per customer?
print("\n========== AVERAGE CUSTOMER SPENDING ==========")

customer_spending = (
    enriched_sales_df
    .groupBy("customer_id", "customer_name")
    .agg(sum("total_amount").alias(
            "customer_total_spending"
        ),count("order_id").alias("total_orders")))

average_customer_spending = customer_spending.agg(
    avg("customer_total_spending").alias(
        "average_spending_per_active_customer"
    ))

average_customer_spending.show(truncate=False)

# QnA: Which city generates the highest revenue?
print("\n========== REVENUE BY CITY ==========")

city_revenue = (
    enriched_sales_df
    .groupBy("city")
    .agg(sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders"),
        avg("total_amount").alias("average_order_value")
    ).orderBy(desc("total_revenue")))

city_revenue.show(truncate=False)
print("Highest Revenue-Generating City:")
city_revenue.show(1, truncate=False)

# QnA: Which product category performs best in each city?
print("\n========== BEST CATEGORY IN EACH CITY ==========")

city_category_performance = (
    enriched_sales_df
    .groupBy("city", "category")
    .agg(
        sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders")
    )
)

city_window = Window.partitionBy("city").orderBy(
    desc("total_revenue")
)

best_category_per_city = (
    city_category_performance
    .withColumn(
        "category_rank",
        row_number().over(city_window)
    ).filter(col("category_rank") == 1).drop("category_rank").orderBy("city"))

best_category_per_city.show(truncate=False)


# saving output as parquet
print("\n========== SAVING PARQUET OUTPUTS ==========")

(
    enriched_sales_df.write
    .mode("overwrite")
    .partitionBy("category")
    .parquet(str(OUTPUT_DIR / "enriched_sales"))
)

parquet_outputs = {
    "category_summary": category_summary,
    "membership_revenue": membership_revenue,
    "customer_order_counts": customer_order_counts,
    "customer_spending": customer_spending,
    "city_revenue": city_revenue,
    "best_category_per_city": best_category_per_city
}

for output_name, output_df in parquet_outputs.items():
    (
        output_df.write
        .mode("overwrite")
        .parquet(str(OUTPUT_DIR / output_name))
    )
    print(f"Saved: output/{output_name}")

# close spark session
spark.stop()

print("\n========================================")
print("RETAIL SALES ANALYTICS PIPELINE COMPLETED")
print("========================================")

