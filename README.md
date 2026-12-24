# Mi primer ETL con PySpark

Proyecto de aprendizaje: un pipeline ETL que procesa los pedidos de un supermercado, provenientes de tres sistemas (online, tienda y móvil).

Está basado en el tutorial de Dataquest [Build Your First ETL Pipeline with PySpark](https://www.dataquest.io/blog/build-your-first-etl-pipeline-with-pyspark/).

## Estado

- [x] **Extract:** leer los tres CSV y unirlos
- [ ] **Transform:** limpiar IDs, precios y fechas; quitar pruebas y duplicados
- [ ] **Load:** guardar el resultado limpio

## Estructura

```
├── data/raw/               # datos originales, no se modifican
│   ├── online_orders.csv
│   ├── store_orders.csv
│   └── mobile_orders.csv
├── src/
│   └── etl_pipeline.py     # las funciones: cómo se hace cada cosa
├── main.py                 # el orden: cuándo se hace
├── guia-etl-pyspark.md     # guía paso a paso
└── requirements.txt
```

## Requisitos

- Python 3.13
- Java 17 o 21

## Instalación

En Windows, con PowerShell y desde la carpeta del proyecto:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Uso

```powershell
.\.venv\Scripts\python.exe main.py
```

El programa lee los tres archivos, los une y muestra cuántos pedidos encontró:

```
Extraidos:  85
```

## Guía

[guia-etl-pyspark.md](guia-etl-pyspark.md) explica cómo construir el pipeline completo en 13 pasos, con el porqué de cada parte.

## Créditos

Los datos de ejemplo provienen del repositorio [dataquestio/tutorials](https://github.com/dataquestio/tutorials/tree/main/pyspark-etl-tutorial).
