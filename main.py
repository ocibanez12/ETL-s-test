# main para ejecutar el pipeline de ETL y para llamar a las funciones varias
from src.etl_pipeline import create_spark_session, extract_all_data


def main():
    spark = None

    try:
        spark = create_spark_session()
        raw_df = extract_all_data(spark)
        print("Extraidos: ", raw_df.count())

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()