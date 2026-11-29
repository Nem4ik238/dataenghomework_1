import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
INT_ORDERS_WITH_PAYMENTS_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

df_orders = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_orders")
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)

df_payments = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_payments")
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

success = F.col("payment_status") == "success"
payment = success & ~F.col("is_refund")

order_payments = df_payments.groupBy("order_id").agg(
    F.count(F.when(payment, 1)).alias("successful_payments_count"),
    F.sum(F.when(payment, F.col("amount"))).alias("paid_amount"),
    (-F.sum(F.when(F.col("is_refund"), F.col("amount")))).alias("refunded_amount"),
    F.min(F.when(payment, F.col("paid_at"))).alias("first_paid_at"),
    F.count(F.when(success, 1)).alias("success_operations_count"),
    F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
    F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
)

df_result = (
    df_orders.join(order_payments, on="order_id", how="left")
    .select(
        "order_id", "customer_id", "ordered_at", "order_date",
        "order_status", "order_amount", "is_test_order",
        F.coalesce("successful_payments_count", F.lit(0)).alias("successful_payments_count"),
        F.coalesce("paid_amount", F.lit(0)).alias("paid_amount"),
        F.coalesce("refunded_amount", F.lit(0)).alias("refunded_amount"),
        "first_paid_at",
        F.coalesce("success_operations_count", F.lit(0)).alias("success_operations_count"),
        F.coalesce("failed_operations_count", F.lit(0)).alias("failed_operations_count"),
        F.coalesce("pending_operations_count", F.lit(0)).alias("pending_operations_count"),
    )
    .withColumn("net_paid_amount", F.col("paid_amount") - F.col("refunded_amount"))
    .withColumn("is_confirmed", (F.col("order_status") == "paid") & (F.col("successful_payments_count") > 0))
)

(
    df_result.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(INT_ORDERS_WITH_PAYMENTS_PATH)
)

print(f"Сохранено: {INT_ORDERS_WITH_PAYMENTS_PATH}")
