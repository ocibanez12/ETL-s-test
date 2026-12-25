# main para ejecutar el pipeline de ETL y para llamar a las funciones varias
import logging
import sys
from src.etl_pipeline import (create_spark_session, 
                              extract_all_data, 
                              transform_order,
                              load_to_csv,
                              create_summary,
                              top_products
)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        stream=sys.stdout,
    )

    logger = logging.getLogger(__name__)
    spark = None

    try:
        spark = create_spark_session()

        # EXTRACT -----
        raw_df = extract_all_data(spark)
        logger.info(f"Extraidos: {raw_df.count()}")

        #TRANSFORM -----
        clean_df = transform_order(raw_df)
        logger.info(f"Limpios: {clean_df.count()}")

        #LOAD
        load_to_csv(clean_df, "data/processed/orders")
        logger.info("Archivo guardado")

        #Resumen

        resumen = create_summary(clean_df)
        resumen.show()

        #Ejercicio 1 
        top_sellers = top_products(clean_df, 5)
        top_sellers.show()

        #Ejercicio 2

        logger.info("Pipeline finalizado")

    except Exception:
        logger.exception("El pipeline fallo")
        raise

    finally:
        if spark is not None:
            spark.stop()

if __name__ == "__main__":
    main()