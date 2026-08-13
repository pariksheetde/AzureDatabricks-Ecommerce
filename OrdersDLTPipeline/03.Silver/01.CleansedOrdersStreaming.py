# LOADING FROM BRONZE LAYER INTO SILVER LAYER
from pyspark import pipelines as dp
import pyspark.sql.functions as F
from pyspark.sql.functions import lit, current_timestamp, to_timestamp, col

# Pipeline name from configuration
PIPELINE_NAME = spark.conf.get("pipeline_name")

# Expectations for data quality (use transformed column names!)
expectations = {
    "valid_InvoiceNo": "InvoiceNo IS NOT NULL",
    "valid_StockCode": "StockCode IS NOT NULL",
    "valid_Country": "Country IS NOT NULL",
    "valid_TotalRevenue": "TotalRevenue IS NOT NULL"
}

@dp.table(
    name="ECOMMERCE.SILVER.ORDERS_CLEANSED",
    comment="TRANSFORMED ORDERS DATA",
    table_properties={"quality": "silver"}
)
@dp.expect_all_or_drop(expectations)
def vehicle_accidents_cleansed_stream():
    # Read from bronze streaming table
    df = spark.readStream.table("ECOMMERCE.BRONZE.ORDERS_RAW")

    # Transformations
    trans_df = (
        df.withColumn("InvoiceNo", col("InvoiceNo").cast("int"))
          .withColumn("INGESTION_LOAD_TIMESTAMP", current_timestamp())
          .withColumn("PIPELINE_NAME", lit(PIPELINE_NAME))
    )

    return trans_df