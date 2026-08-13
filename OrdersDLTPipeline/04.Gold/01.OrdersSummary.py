# LOADING FROM SILVER LAYER INTO GOLD LAYER
from pyspark import pipelines as dp
import pyspark.sql.functions as F

PIPELINE_NAME = spark.conf.get("pipeline_name")

@dp.materialized_view(
    name="ECOMMERCE.GOLD.ORDERS_SUMMARY",
    comment="Aggregated orders summary ",
    table_properties={"quality": "gold", 
                      'delta.enableDeletionVectors' : 'true', 
                      'delta.enableRowTracking' : 'true',
                      'delta.enableChangeDataFeed' : 'true'}
)
def injury_details():
    # Read silver table
    orders_streaming_df = spark.read.table("ECOMMERCE.SILVER.ORDERS_CLEANSED")

    # Group, aggregate, filter (HAVING), and order
    invoice_agg_df = (
        orders_streaming_df.groupBy("Country", "InvoiceNo")
            .agg(
                F.count("StockCode").alias("NUMBER_OF_STOCKCODE"),
                F.sum("Quantity").alias("TOTAL_QTY"),
                F.count("TotalRevenue").alias("TOTAL_SALES")
            )
            .filter(
                (F.col("NUMBER_OF_STOCKCODE") > 1) &
                (F.col("TOTAL_QTY") > 1) &
                (F.col("TOTAL_SALES") > 1)
            )
            # .orderBy("BOROUGH", "LOCATION")
    )

    return invoice_agg_df