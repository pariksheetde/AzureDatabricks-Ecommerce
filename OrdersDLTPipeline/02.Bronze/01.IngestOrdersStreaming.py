# LOADING RAW FILES FROM VOLUME INTO BRONZE LAYER
from pyspark import pipelines as dp
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType

PIPELINE_NAME = spark.conf.get('pipeline_name')
file_path = '/Volumes/ecommerce/landing/operational_data/orders/' 

@dp.create_table(
    name = 'ECOMMERCE.BRONZE.ORDERS_RAW',
    comment = 'RAW ORDERS DATA',
    table_properties = {'quality' : 'bronze'},
    # schema = bronze_schema,
    private = False
)

def bronze_vehicle_crashes():
    df = (
        spark.readStream
             .format('cloudFiles')
             .option("cloudFiles.format", "csv")
             .option('header','true')
             .option("recursiveFileLookup", "true")
             .load(file_path)
             .select("*")
             .withColumn('INPUT_FILE_NAME', F.col('_metadata.file_path'))
             .withColumn('INGESTION_LOAD_TIMESTAMP', F.current_timestamp())
             .withColumn('PIPELINE_NAME', F.lit(PIPELINE_NAME))
    )
    # for c in df.columns:
    #     df = df.withColumnRenamed(c, c.replace(" ", "_"))
    return df