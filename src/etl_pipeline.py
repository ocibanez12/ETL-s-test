# etl_pipeline para crear la sesion de spark y 
# para extraer los datos de los archivos csv, bd , etc..
import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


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

    online_orders = online_orders.withColumn("source", F.lit("online"))
    store_orders = store_orders.withColumn("source", F.lit("store"))
    mobile_orders = mobile_orders.withColumn("source", F.lit("mobile"))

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
    logger.info(f"Leyendo {input_path}")
    return spark.read.csv(input_path, header=True, schema=schema)

def clean_customer_id(df):
    es_numero = F.col("customer_id").rlike("^[0-9]+$")
    return df.withColumn(
        "customer_id", 
        F.when(
            es_numero, F.concat(F.lit("CUST_"), F.col("customer_id"))
        )
        .otherwise(F.col("customer_id"))
        )

def clean_price(df):
    solo_numero = F.regexp_replace(F.col("price"), r"[^0-9.\-]", "")
    return(
        df.withColumn("unit_price", solo_numero.cast("double"))
        .drop("price")
    )

def cast_types(df):
    return (
        df.withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    )

def remove_null(df):
    df = df.filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
    is_test = (
        F.upper(F.col("customer_id")).contains("TEST")
        | F.upper(F.coalesce(F.col("product_name"), F.lit(""))).contains("TEST")
    )
    return df.filter(~is_test)

def remove_duplicates(df):
    return df.dropDuplicates(["order_id"])

def add_total_amount(df):
    return df.withColumn(
        "total_amount",
        F.round(F.col("unit_price") * F.col("quantity"), 2)
    )

def transform_order(df):
    df = clean_customer_id(df)
    df = clean_price(df)
    df = cast_types(df)
    df = remove_null(df)
    df = remove_duplicates(df)
    df = add_total_amount(df)
    return df

def load_to_csv(df, output_path, file_name):
    os.makedirs(output_path, exist_ok=True)
    df.toPandas().to_csv(f"{output_path}/{file_name}.csv", index=False)

def create_summary(df):
    return(
        df.groupBy("region")
        .agg(
            F.count("*").alias("pedidos"),
            F.round(F.sum("total_amount"), 2).alias("ingresos"),
        )
        .orderBy(F.desc("ingresos"))
    )

#Ejercicio 1
def top_products(df, n):
    return (df.groupBy("product_name")
    .agg(
        F.sum("quantity").alias("quantity"),
        F.round(F.sum("total_amount"), 2).alias("most_selled")
    )
    .orderBy(F.desc("most_selled"))
    ).limit(n)

#Ejercicio 2
def order_by_month(df):
    return (df.groupBy(F.month("order_date").alias("Mes")).agg(
        F.sum("quantity").alias("Cantidad")).orderBy("Mes")
    )

#Ejercicio 3
def origen(df):
    return(df.groupBy("source")
           .agg(
                F.count("*").alias("cantidad"),
                F.round(F.sum("total_amount"), 2).alias("top_seller")
                )
            .orderBy(F.desc("top_seller")
           )
    )

#Ejercicio 4
def descarte(df):
    is_null = F.col("order_id").isNull() | F.col("customer_id").isNull()
    is_test = (
            F.upper(F.col("customer_id")).contains("TEST")
            | F.upper(F.coalesce(F.col("product_name"), F.lit(""))).contains("TEST")
        )  
    df_descarte = df.filter(is_test | is_null)         
    return df_descarte

#Ejercicio 5
def resumen_sql(spark ,df):
    df.createOrReplaceTempView("orders")
    return spark.sql(
        """
        SELECT 
            region,
            COUNT(*) AS pedidos,
            ROUND(SUM(total_amount), 2) AS ingresos
        FROM orders
        GROUP BY region
        ORDER BY ingresos DESC;

    """)


