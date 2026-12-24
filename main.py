# main para ejecutar el pipeline de ETL y para llamar a las funciones varias
from src.etl_pipeline import (create_spark_session, 
                              extract_all_data, 
                              transform_order,
                              load_to_csv
)


def main():
    spark = None

    try:
        spark = create_spark_session()
        raw_df = extract_all_data(spark)

        clean_df = transform_order(raw_df)

        print("Extraidos: ", raw_df.count())
        print("Limpios: ", clean_df.count())

        load_to_csv(clean_df, "data/processed/orders")
        print("Archivo guardado")

        

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()