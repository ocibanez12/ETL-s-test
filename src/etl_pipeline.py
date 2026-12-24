# etl_pipeline para crear la sesion de spark y 
# para extraer los datos de los archivos csv, bd , etc..
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Market_data_ETL")                       # nombre de la aplicación
        .master("local[*]")                            # usa todos los núcleos
        .config("spark.sql.shuffle.partitions", "4")   # por defecto son 200
        .getOrCreate()
    )

def extract_all_data(spark):
    online_orders = extract_sales_data(spark, "data/raw/online_orders.csv")
    store_orders = extract_sales_data(spark, "data/raw/store_orders.csv")
    mobile_orders = extract_sales_data(spark, "data/raw/mobile_orders.csv")
    return online_orders.unionByName(store_orders).unionByName(mobile_orders)

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("price", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("region", StringType(), True),
])

def extract_sales_data(spark, input_path):
    return spark.read.csv(input_path, header=True, schema=schema)



