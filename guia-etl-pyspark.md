# Guía: ETL con PySpark, paso a paso

Vas a construir el pipeline del tutorial de Dataquest *Build Your First ETL Pipeline with PySpark* avanzando en dos archivos a la vez. Los datos son pedidos de un supermercado que llegan de tres sistemas: online, tienda y móvil.

**Cada paso tiene el mismo ciclo:**

1. 🔧 Escribes una función en `src/etl_pipeline.py`.
2. 🎬 La importas y la llamas en `main.py`.
3. ▶️ Ejecutas y compruebas el resultado.
4. 🤔 Lees el porqué.

No pases al siguiente paso hasta que el actual funcione. Así, si algo falla, sabes que el problema está en lo último que escribiste.

**Contenido**

- [Antes de empezar](#antes-de-empezar)
- [Paso 1. Encender y apagar Spark](#paso-1-encender-y-apagar-spark)
- [Paso 2. Leer un archivo](#paso-2-leer-un-archivo)
- [Paso 3. Leer y unir los tres archivos](#paso-3-leer-y-unir-los-tres-archivos)
- [Paso 4. Unificar los ID de cliente](#paso-4-unificar-los-id-de-cliente)
- [Paso 5. Limpiar los precios](#paso-5-limpiar-los-precios)
- [Paso 6. Convertir los tipos](#paso-6-convertir-los-tipos)
- [Paso 7. Quitar nulos y pruebas](#paso-7-quitar-nulos-y-pruebas)
- [Paso 8. Quitar duplicados](#paso-8-quitar-duplicados)
- [Paso 9. Calcular el total](#paso-9-calcular-el-total)
- [Paso 10. Ordenar main con transform_orders](#paso-10-ordenar-main-con-transform_orders)
- [Paso 11. Guardar el resultado](#paso-11-guardar-el-resultado)
- [Paso 12. Crear un resumen](#paso-12-crear-un-resumen)
- [Paso 13. Logging y manejo de errores](#paso-13-logging-y-manejo-de-errores)
- [Los dos archivos completos](#los-dos-archivos-completos)
- [Errores comunes](#errores-comunes)
- [Ejercicios](#ejercicios)
- [Chuleta](#chuleta)

---

## Antes de empezar

### Qué es un ETL

| Etapa | Qué hace | Pasos |
|---|---|---|
| **Extract** | Lee los datos de su origen | 2 y 3 |
| **Transform** | Los limpia y les da forma | 4 a 10 |
| **Load** | Los guarda para que otros los usen | 11 |

### El papel de cada archivo

| Archivo | Responde a | Contiene |
|---|---|---|
| `src/etl_pipeline.py` | **¿Cómo** se hace? | Las funciones |
| `main.py` | **¿Cuándo** se hace? | Las llamadas, en orden |

Piensa en una cocina: `etl_pipeline.py` tiene las recetas y `main.py` decide qué se cocina y en qué orden. Una receta no hace nada hasta que alguien la prepara; una función tampoco hace nada hasta que la llamas.

### Cómo se conectan

```python
# En src/etl_pipeline.py: DEFINES la función
def limpiar(df):          # df: lo que la función recibe
    return df.dropna()    # return: lo que la función entrega

# En main.py: la IMPORTAS y la LLAMAS
from src.etl_pipeline import limpiar

resultado = limpiar(datos)   # datos entra como df; lo entregado queda en resultado
```

Fíjate en que los nombres pueden ser distintos: lo que en `main.py` se llama `datos`, dentro de la función se llama `df`.

### Prepara el proyecto

Dentro de `pyspark-etl-tutorial`, crea la carpeta `src` y el archivo vacío `etl_pipeline.py`:

```
pyspark-etl-tutorial/
├── data/
│   └── raw/              # originales, no se tocan
├── src/
│   └── etl_pipeline.py   # lo creas tú
└── main.py               # ya existe
```

Si todavía no tienes el entorno virtual, créalo desde esa misma carpeta:

```powershell
py -3.13 -m venv .venv
```

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

En cada paso ejecutarás siempre lo mismo, también desde esa carpeta:

```powershell
.\.venv\Scripts\python.exe main.py
```

Es normal que Spark muestre advertencias al iniciar, por ejemplo sobre `winutils` o `HADOOP_HOME`.

---

## Paso 1. Encender y apagar Spark

La `SparkSession` es la puerta de entrada a Spark: sin ella no puedes leer ni procesar nada.

### 🔧 En `src/etl_pipeline.py`

Es lo primero que escribes en el archivo:

```python
from pyspark.sql import SparkSession


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Grocery_Daily_ETL")
        .master("local[*]")                            # usa todos los núcleos
        .config("spark.sql.shuffle.partitions", "4")   # por defecto son 200
        .getOrCreate()
    )
```

### 🎬 En `main.py`

Reemplaza todo el contenido:

```python
from src.etl_pipeline import create_spark_session


def main():
    spark = None

    try:
        spark = create_spark_session()
        print("Versión de Spark:", spark.version)

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
```

### ▶️ Resultado esperado

```
Versión de Spark: 4.0.1
```

### 🤔 Por qué

- **`return`**: entrega la sesión a `main.py`. Sin él, `spark` valdría `None`.
- **`spark.stop()` va en `main.py`**: si estuviera en la función, Spark se cerraría antes de que pudieras usarlo.
- **`finally`**: se ejecuta siempre, haya error o no, así que Spark nunca queda abierto.
- **`spark = None` al principio**: si Spark no logra iniciar, la variable igual existe y `finally` no provoca un segundo error.
- **`if __name__ == "__main__"`**: el pipeline arranca solo cuando ejecutas este archivo, no cuando otro lo importa.
- **4 particiones**: con 85 filas, repartir el trabajo en 200 partes solo lo hace más lento.

---

## Paso 2. Leer un archivo

Un **DataFrame** es una tabla con columnas, nombres y tipos. El **esquema** describe esas columnas.

### 🔧 En `src/etl_pipeline.py`

Agrega este import arriba, junto al otro:

```python
from pyspark.sql.types import StructType, StructField, StringType
```

Debajo de los imports, fuera de cualquier función, define el esquema:

```python
schema = StructType([
    StructField("order_id", StringType(), True),   # True = admite nulos
    StructField("customer_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("price", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("region", StringType(), True),
])
```

Al final del archivo, agrega la función:

```python
def extract_sales_data(spark, input_path):
    return spark.read.csv(input_path, header=True, schema=schema)
```

### 🎬 En `main.py`

Actualiza el import:

```python
from src.etl_pipeline import create_spark_session, extract_sales_data
```

Dentro del `try`, reemplaza el `print` de la versión por:

```python
        online = extract_sales_data(spark, "data/raw/online_orders.csv")
        online.printSchema()
        online.show(3)
        print("Filas:", online.count())
```

### ▶️ Resultado esperado

Todas las columnas de tipo `string`, una tabla con 3 pedidos y:

```
Filas: 28
```

### 🤔 Por qué

- **La función recibe `input_path`**: así una sola función sirve para los tres archivos. La ruta la decide quien la llama.
- **La función recibe `spark`**: la variable `spark` vive en `main.py`; la función solo puede usarla si se la pasas.
- **El precio como texto**: hay valores como `$2.99`. Si lo declaras como número, Spark no puede leerlos y los deja en `null` sin avisar. Primero lees, después limpias y al final conviertes.

### 💡 Concepto clave: Spark es perezoso

Spark no hace el trabajo cuando se lo describes, sino cuando le pides un resultado.

| Transformaciones (solo planifican) | Acciones (ejecutan) |
|---|---|
| `select`, `filter`, `withColumn`, `drop` | `show`, `count` |
| `dropDuplicates`, `unionByName`, `groupBy().agg()` | `collect`, `toPandas`, `write` |

Por eso un error en los datos puede aparecer en el `count()`, aunque la causa esté varias líneas antes.

---

## Paso 3. Leer y unir los tres archivos

### 🔧 En `src/etl_pipeline.py`

```python
def extract_all_data(spark):
    online = extract_sales_data(spark, "data/raw/online_orders.csv")
    store = extract_sales_data(spark, "data/raw/store_orders.csv")
    mobile = extract_sales_data(spark, "data/raw/mobile_orders.csv")
    return online.unionByName(store).unionByName(mobile)
```

### 🎬 En `main.py`

```python
from src.etl_pipeline import create_spark_session, extract_all_data
```

Reemplaza las cuatro líneas de `online` por:

```python
        raw_df = extract_all_data(spark)
        print("Extraídos:", raw_df.count())
```

### ▶️ Resultado esperado

```
Extraídos: 85
```

Son 28 de online, 28 de tienda y 29 de móvil.

### 🤔 Por qué

- **Una función llama a otra**: `extract_all_data` usa `extract_sales_data`. Como están en el mismo archivo, no hay que importarla.
- **`main.py` ya no importa `extract_sales_data`**: solo importa lo que llama directamente.
- **`unionByName` y no `union`**: empareja columnas por nombre. `union` lo hace por posición y mezclaría los datos si un archivo trae otro orden.

✅ **Terminaste Extract.** Tu `main.py` debería verse así:

```python
from src.etl_pipeline import create_spark_session, extract_all_data


def main():
    spark = None

    try:
        spark = create_spark_session()

        raw_df = extract_all_data(spark)
        print("Extraídos:", raw_df.count())

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
```

---

## Paso 4. Unificar los ID de cliente

**Problema:** algunos clientes son `CUST_5421` y otros solo `8823`.

### 🔧 En `src/etl_pipeline.py`

Agrega este import arriba. Lo usarás en todas las funciones que siguen:

```python
from pyspark.sql import functions as F
```

Y al final, la función:

```python
def clean_customer_id(df):
    es_numero = F.col("customer_id").rlike("^[0-9]+$")
    return df.withColumn(
        "customer_id",
        F.when(es_numero, F.concat(F.lit("CUST_"), F.col("customer_id")))
         .otherwise(F.col("customer_id"))
    )
```

### 🎬 En `main.py`

La lista de imports va creciendo, así que usa paréntesis:

```python
from src.etl_pipeline import (
    create_spark_session,
    extract_all_data,
    clean_customer_id,
)
```

Debajo del `print` de extraídos:

```python
        df = clean_customer_id(raw_df)
        df.select("order_id", "customer_id").show(3)
```

### ▶️ Resultado esperado

El segundo cliente pasó de `8823` a `CUST_8823`:

```
+--------+-----------+
|order_id|customer_id|
+--------+-----------+
|ORD_1001|  CUST_5421|
|ORD_1002|  CUST_8823|
|ORD_1003|  CUST_9912|
+--------+-----------+
```

### 🤔 Por qué

- **`df = ...`**: un DataFrame no se modifica; cada operación devuelve uno nuevo. Si no guardas el resultado, se pierde.
- **`withColumn`**: crea una columna, o la reemplaza si ya existe.
- **`F.when(...).otherwise(...)`**: es el `if / else` de las columnas.
- **`F.lit("CUST_")`**: convierte un texto fijo en algo que Spark puede combinar con columnas.
- **`^[0-9]+$`**: significa "solo dígitos, de principio a fin".
- **`functions as F`**: el tutorial usa `import *`, que reemplaza funciones de Python como `sum` o `round`. Con `F.` siempre sabes cuál usas.

---

## Paso 5. Limpiar los precios

**Problema:** hay `$2.99` y también `3.49`.

### 🔧 En `src/etl_pipeline.py`

```python
def clean_price(df):
    solo_numero = F.regexp_replace(F.col("price"), r"[^0-9.\-]", "")
    return (
        df.withColumn("unit_price", solo_numero.cast("double"))
          .drop("price")
    )
```

### 🎬 En `main.py`

Agrega `clean_price` a los imports. Reemplaza el `show` del paso anterior por:

```python
        df = clean_price(df)
        df.select("order_id", "unit_price").show(3)
```

### ▶️ Resultado esperado

```
+--------+----------+
|order_id|unit_price|
+--------+----------+
|ORD_1001|      2.99|
|ORD_1002|      3.49|
|ORD_1003|       4.5|
+--------+----------+
```

### 🤔 Por qué

- **Ahora pasas `df` y no `raw_df`**: `df` ya trae los ID corregidos. Si pasaras `raw_df`, perderías el paso 4. Es una cadena: lo que sale de una función entra en la siguiente.
- **`[^0-9.\-]`**: significa "todo lo que no sea dígito, punto o guion"; se reemplaza por nada.
- **Limpiar antes de convertir**: en Spark 4, convertir `$2.99` directamente a número detiene el programa.
- **`double`**: basta para aprender. Para dinero real se prefiere `decimal(10,2)`, que evita pequeños errores de redondeo.

---

## Paso 6. Convertir los tipos

**Problema:** la cantidad y la fecha siguen siendo texto.

### 🔧 En `src/etl_pipeline.py`

```python
def cast_types(df):
    return (
        df.withColumn("quantity", F.col("quantity").cast("int"))
          .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    )
```

### 🎬 En `main.py`

Agrega `cast_types` a los imports. Reemplaza el `show` anterior por:

```python
        df = cast_types(df)
        df.printSchema()
```

### ▶️ Resultado esperado

En el esquema, `quantity` aparece como `integer`, `order_date` como `date` y `unit_price` como `double`.

### 🤔 Por qué

- **Convertir la cantidad**: para poder multiplicarla y sumarla.
- **Convertir la fecha**: para ordenar, extraer el mes o calcular días.
- **`MM` y `mm`**: `MM` es mes y `mm` es minutos. Confundirlos es un error clásico.

> **¿Fechas en varios formatos?** El README dice que las hay, pero en estos archivos todas son `yyyy-MM-dd`. En un caso real, puedes probar varios formatos y quedarte con el primero que funcione:
>
> ```python
> F.coalesce(
>     F.try_to_timestamp("order_date", F.lit("yyyy-MM-dd")),
>     F.try_to_timestamp("order_date", F.lit("MM/dd/yyyy")),
> ).cast("date")
> ```

---

## Paso 7. Quitar nulos y pruebas

**Problema:** hay pedidos sin cliente y otros de prueba, como `TEST_USER`.

### 🔧 En `src/etl_pipeline.py`

```python
def remove_invalid(df):
    df = df.filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
    es_prueba = (
        F.upper(F.col("customer_id")).contains("TEST")
        | F.upper(F.coalesce(F.col("product_name"), F.lit(""))).contains("TEST")
    )
    return df.filter(~es_prueba)
```

### 🎬 En `main.py`

Agrega `remove_invalid` a los imports. Reemplaza el `printSchema` por:

```python
        df = remove_invalid(df)
        print("Sin nulos ni pruebas:", df.count())
```

### ▶️ Resultado esperado

```
Extraídos: 85
Sin nulos ni pruebas: 78
```

Se eliminan 7 filas: 3 sin cliente y 4 de prueba.

### 🤔 Por qué

- **`&`, `|` y `~`**: son "y", "o" y "no" para columnas. Las palabras `and`, `or` y `not` de Python no funcionan aquí. Si usas comparaciones, cada una va entre paréntesis: `(F.col("a") == 1) & (F.col("b") > 2)`.
- **`isNotNull()`**: `null` significa "no se sabe". Compararlo con `==` nunca da verdadero, por eso existe este método.
- **`F.coalesce(..., F.lit(""))`**: cambia un producto nulo por texto vacío. Sin esto, la condición daría `null` y `filter` eliminaría la fila **sin avisar**.
- **`F.upper`**: así también detecta `test` o `Test`.

---

## Paso 8. Quitar duplicados

**Problema:** hay pedidos repetidos, normalmente porque un sistema los envió dos veces.

### 🔧 En `src/etl_pipeline.py`

```python
def remove_duplicates(df):
    return df.dropDuplicates(["order_id"])
```

### 🎬 En `main.py`

Agrega `remove_duplicates` a los imports. Debajo del `print` anterior:

```python
        df = remove_duplicates(df)
        print("Sin duplicados:", df.count())
```

### ▶️ Resultado esperado

```
Extraídos: 85
Sin nulos ni pruebas: 78
Sin duplicados: 75
```

### 🤔 Por qué

- **Solo por `order_id`**: es lo que identifica a un pedido. Dos pedidos distintos sí pueden tener el mismo cliente y producto.
- **Cuidado**: si dos filas tienen el mismo `order_id` pero datos distintos, Spark no garantiza cuál conserva.
- **Una función de una línea vale la pena**: su nombre explica la intención, y si la regla cambia, la corriges en un solo lugar.

---

## Paso 9. Calcular el total

### 🔧 En `src/etl_pipeline.py`

```python
def add_total_amount(df):
    return df.withColumn(
        "total_amount",
        F.round(F.col("unit_price") * F.col("quantity"), 2)
    )
```

### 🎬 En `main.py`

Agrega `add_total_amount` a los imports. Debajo del último `print`:

```python
        df = add_total_amount(df)
        df.select("order_id", "unit_price", "quantity", "total_amount").orderBy("order_id").show(3)
```

### ▶️ Resultado esperado

```
+--------+----------+--------+------------+
|order_id|unit_price|quantity|total_amount|
+--------+----------+--------+------------+
|MOB_3001|      3.99|       2|        7.98|
|MOB_3002|       5.5|       1|         5.5|
|MOB_3003|      3.25|       2|         6.5|
+--------+----------+--------+------------+
```

### 🤔 Por qué

- **Va después de los pasos 5 y 6**: necesita el precio y la cantidad como números. El orden de las llamadas en `main.py` importa.
- **`orderBy`**: Spark no garantiza el orden de las filas; si te importa, tienes que pedirlo.

---

## Paso 10. Ordenar main con transform_orders

Tu `main.py` ya funciona, pero tiene seis llamadas de limpieza seguidas. Vas a agruparlas en una sola función. Esto se llama **refactorizar**: mejorar cómo está organizado el código sin cambiar lo que hace.

### 🔧 En `src/etl_pipeline.py`

```python
def transform_orders(df):
    df = clean_customer_id(df)
    df = clean_price(df)
    df = cast_types(df)
    df = remove_invalid(df)
    df = remove_duplicates(df)
    df = add_total_amount(df)
    return df
```

### 🎬 En `main.py`

Los seis imports de limpieza se reemplazan por uno:

```python
from src.etl_pipeline import (
    create_spark_session,
    extract_all_data,
    transform_orders,
)
```

Y las seis llamadas, con sus `print` y `show`, por una:

```python
        clean_df = transform_orders(raw_df)
        print("Limpios:", clean_df.count())
```

### ▶️ Resultado esperado

```
Extraídos: 85
Limpios: 75
```

Si sigue dando 75, el cambio no rompió nada.

### 🤔 Por qué

- **`main.py` se lee como un resumen**: extraer, transformar, guardar. Los detalles están en el otro archivo.
- **Las funciones pequeñas siguen existiendo**: cuando algo falle, puedes volver a llamarlas una por una desde `main.py`, como hiciste en los pasos 4 a 9.
- **`clean_df` y no `raw_df`**: conservas ambos y puedes comparar el antes y el después.

✅ **Terminaste Transform.**

---

## Paso 11. Guardar el resultado

### 🔧 En `src/etl_pipeline.py`

Agrega este import en la primera línea del archivo:

```python
import os
```

Y al final, la función:

```python
def load_to_csv(df, output_path):
    os.makedirs(output_path, exist_ok=True)
    df.toPandas().to_csv(f"{output_path}/orders.csv", index=False)
```

### 🎬 En `main.py`

Agrega `load_to_csv` a los imports. Debajo del `print` de limpios:

```python
        load_to_csv(clean_df, "data/processed/orders")
        print("Archivo guardado")
```

### ▶️ Resultado esperado

Aparece el archivo `data/processed/orders/orders.csv`, con 75 pedidos más la fila de encabezados.

### 🤔 Por qué

- **Sin `return`**: esta función no entrega datos, hace algo: crear un archivo. Por eso en `main.py` la llamas sin guardar el resultado en una variable.
- **Una carpeta distinta de `raw`**: los originales nunca se modifican, así puedes repetir el proceso las veces que quieras.
- **`toPandas()`**: en Windows, `df.write` falla si no están configuradas las utilidades de Hadoop. Pasar por pandas lo evita.
- **Su límite**: `toPandas()` trae todo a la memoria de tu equipo. Con 75 filas no hay problema; con millones, sí.

> En un entorno de trabajo real lo habitual es `df.write.mode("overwrite").parquet("ruta")`. Parquet conserva los tipos de las columnas y suele ocupar menos que un CSV.

> En la solución oficial, esta función también recibe `spark`: `load_to_csv(spark, clean_df, ruta)`. Lo que pasas al llamarla debe coincidir con lo que la función recibe.

✅ **Terminaste Load.** Ya tienes un ETL completo; lo que sigue lo mejora.

---

## Paso 12. Crear un resumen

### 🔧 En `src/etl_pipeline.py`

```python
def create_summary(df):
    return (
        df.groupBy("region")
          .agg(
              F.count("*").alias("pedidos"),
              F.round(F.sum("total_amount"), 2).alias("ingresos"),
          )
          .orderBy(F.desc("ingresos"))
    )
```

### 🎬 En `main.py`

Agrega `create_summary` a los imports. Debajo del `print` de archivo guardado:

```python
        summary = create_summary(clean_df)
        summary.show()
```

### ▶️ Resultado esperado

```
+------+-------+--------+
|region|pedidos|ingresos|
+------+-------+--------+
|  West|     19|  191.66|
| South|     19|  185.27|
|  East|     19|  171.06|
| North|     18|  119.88|
+------+-------+--------+
```

### 🤔 Por qué

- **La función devuelve la tabla y `main.py` la muestra**: así puedes mostrarla, guardarla o ambas cosas sin cambiar la función.
- **`groupBy` + `agg`**: agrupa las filas por región y calcula un valor por grupo.
- **`alias`**: le pone nombre a la columna calculada.
- **Shuffle**: para agrupar, Spark tiene que juntar filas que están en particiones distintas. Es de lo más costoso que hace, por eso conviene filtrar antes de agrupar.

---

## Paso 13. Logging y manejo de errores

Los `print` sirven para aprender. Un pipeline de verdad usa **logging**, que agrega la hora y la gravedad de cada mensaje.

### 🔧 En `src/etl_pipeline.py`

Agrega este import arriba, junto a `import os`:

```python
import logging
```

Debajo de todos los imports:

```python
logger = logging.getLogger(__name__)
```

Agrega un mensaje al principio de `extract_sales_data`:

```python
def extract_sales_data(spark, input_path):
    logger.info(f"Leyendo {input_path}")
    return spark.read.csv(input_path, header=True, schema=schema)
```

### 🎬 En `main.py`

Son tres cambios:

1. Configura el logging al principio de `main()`.
2. Cambia cada `print(...)` por `logger.info(...)`.
3. Agrega un `except` entre `try` y `finally`.

El resultado está en la siguiente sección.

### ▶️ Resultado esperado

Mensajes con esta forma, uno por cada archivo leído y por cada etapa:

```
2026-01-15 10:30:00,123 - INFO - Leyendo data/raw/online_orders.csv
```

Ahora provoca un error a propósito: cambia el nombre de un archivo en `extract_all_data`, ejecuta y mira qué muestra el log. Después déjalo como estaba.

### 🤔 Por qué

- **Se configura solo en `main.py`**: el programa principal decide el formato y el destino; las funciones solo envían mensajes.
- **`level=logging.INFO`**: por defecto solo se ven advertencias y errores.
- **`logger.exception`**: registra tu mensaje y el detalle completo del error.
- **`raise`**: vuelve a lanzar el error para que el programa termine como fallido. Sin él, parecería que todo salió bien.

---

## Los dos archivos completos

Úsalos para comparar cuando termines, o si te pierdes en algún paso.

<details>
<summary><strong>Ver <code>src/etl_pipeline.py</code></strong></summary>

```python
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

logger = logging.getLogger(__name__)

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("price", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("region", StringType(), True),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Grocery_Daily_ETL")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


# ---------- EXTRACT ----------

def extract_sales_data(spark, input_path):
    logger.info(f"Leyendo {input_path}")
    return spark.read.csv(input_path, header=True, schema=schema)


def extract_all_data(spark):
    online = extract_sales_data(spark, "data/raw/online_orders.csv")
    store = extract_sales_data(spark, "data/raw/store_orders.csv")
    mobile = extract_sales_data(spark, "data/raw/mobile_orders.csv")
    return online.unionByName(store).unionByName(mobile)


# ---------- TRANSFORM ----------

def clean_customer_id(df):
    es_numero = F.col("customer_id").rlike("^[0-9]+$")
    return df.withColumn(
        "customer_id",
        F.when(es_numero, F.concat(F.lit("CUST_"), F.col("customer_id")))
         .otherwise(F.col("customer_id"))
    )


def clean_price(df):
    solo_numero = F.regexp_replace(F.col("price"), r"[^0-9.\-]", "")
    return (
        df.withColumn("unit_price", solo_numero.cast("double"))
          .drop("price")
    )


def cast_types(df):
    return (
        df.withColumn("quantity", F.col("quantity").cast("int"))
          .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    )


def remove_invalid(df):
    df = df.filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
    es_prueba = (
        F.upper(F.col("customer_id")).contains("TEST")
        | F.upper(F.coalesce(F.col("product_name"), F.lit(""))).contains("TEST")
    )
    return df.filter(~es_prueba)


def remove_duplicates(df):
    return df.dropDuplicates(["order_id"])


def add_total_amount(df):
    return df.withColumn(
        "total_amount",
        F.round(F.col("unit_price") * F.col("quantity"), 2)
    )


def transform_orders(df):
    df = clean_customer_id(df)
    df = clean_price(df)
    df = cast_types(df)
    df = remove_invalid(df)
    df = remove_duplicates(df)
    df = add_total_amount(df)
    return df


# ---------- LOAD ----------

def load_to_csv(df, output_path):
    os.makedirs(output_path, exist_ok=True)
    df.toPandas().to_csv(f"{output_path}/orders.csv", index=False)


# ---------- RESUMEN ----------

def create_summary(df):
    return (
        df.groupBy("region")
          .agg(
              F.count("*").alias("pedidos"),
              F.round(F.sum("total_amount"), 2).alias("ingresos"),
          )
          .orderBy(F.desc("ingresos"))
    )
```

</details>

<details>
<summary><strong>Ver <code>main.py</code></strong></summary>

```python
import logging
import sys

from src.etl_pipeline import (
    create_spark_session,
    extract_all_data,
    transform_orders,
    load_to_csv,
    create_summary,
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

        # EXTRACT
        raw_df = extract_all_data(spark)
        logger.info(f"Extraídos: {raw_df.count()}")

        # TRANSFORM
        clean_df = transform_orders(raw_df)
        logger.info(f"Limpios: {clean_df.count()}")

        # LOAD
        load_to_csv(clean_df, "data/processed/orders")
        logger.info("Archivo guardado")

        # RESUMEN
        summary = create_summary(clean_df)
        summary.show()

        logger.info("Pipeline terminado")

    except Exception:
        logger.exception("El pipeline falló")
        raise

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
```

</details>

---

## Errores comunes

### Al conectar los dos archivos

| Mensaje | Causa probable | Qué hacer |
|---|---|---|
| `No module named 'src'` | Falta la carpeta `src` | Créala junto a `main.py` |
| `cannot import name '...'` | La función no existe, está mal escrita o no guardaste el archivo | Compara el nombre en ambos archivos y guarda |
| `name '...' is not defined` | Llamas a la función sin importarla | Agrégala a los imports |
| `missing 1 required positional argument` | Te faltó pasar un dato al llamar | Compara la llamada con la línea `def` |
| `'NoneType' object has no attribute ...` | A la función le falta `return`, o escribiste `df = df.show()` | Agrega el `return`; llama a `show()` aparte |

### De Spark

| Mensaje | Causa probable | Qué hacer |
|---|---|---|
| `UNRESOLVED_COLUMN` | La columna no existe o ya la eliminaste | Revisa con `df.printSchema()` |
| `PATH_NOT_FOUND` | Ejecutaste desde otra carpeta | Ejecuta desde `pyspark-etl-tutorial` |
| `CANNOT_CONVERT_COLUMN_INTO_BOOL` | Usaste `and`/`or`, o faltan paréntesis | Usa `&`, `\|`, `~` y paréntesis |
| `CAST_INVALID_INPUT` | Un texto no se puede convertir a número | Límpialo antes o usa `try_cast` |
| `CANNOT_PARSE_TIMESTAMP` | La fecha tiene otro formato | Revisa el formato o usa `try_to_timestamp` |
| `HADOOP_HOME ... unset` al escribir | Limitación de Spark en Windows | Guarda con `toPandas().to_csv(...)` |
| `Python worker` se cae | Usaste `createDataFrame([...])` o una UDF en Windows | Lee desde CSV y usa las funciones de `F` |

**Para leer un error de Spark**, no te asustes por su largo. Busca el texto en mayúsculas entre corchetes, como `[PATH_NOT_FOUND]`, y la última línea de *tu* código que aparece.

---

## Ejercicios

En todos, sigue el mismo ciclo: función en `etl_pipeline.py`, llamada en `main.py`, ejecutar.

1. **Productos más vendidos.** Crea `top_products(df, n)`, que devuelva los `n` productos con más ingresos. *(pista: `.limit(n)`)*
2. **Pedidos por mes.** Crea `orders_by_month(df)`. *(pista: `F.month("order_date")`)*
3. **Origen del pedido.** Agrega una columna `source` que diga `online`, `store` o `mobile`, y averigua cuál vendió más. *(pista: `F.lit` antes de unir)*
4. **Filas descartadas.** Crea una función que devuelva los pedidos inválidos y guárdalos en otro archivo para revisarlos.
5. **Con SQL.** Repite el resumen por región usando `df.createOrReplaceTempView("orders")` y `spark.sql("SELECT ...")`.

---

## Chuleta

```python
# Leer y explorar
spark.read.csv(ruta, header=True, schema=schema)
df.printSchema(); df.show(5); df.count()

# Columnas
F.col("x"); F.lit(1)
df.select("a", "b"); df.withColumn("n", expr); df.drop("a")
df.withColumnRenamed("viejo", "nuevo")

# Filas
df.filter((cond1) & (cond2)); df.dropDuplicates(["id"])
df.dropna(subset=["id"]); df.fillna({"a": 0})

# Texto
F.upper(c); F.trim(c); F.concat(a, b)
F.regexp_replace(c, patron, nuevo); c.rlike(patron); c.contains("X")

# Tipos y fechas
c.cast("int"); c.try_cast("double")
F.to_date(c, "yyyy-MM-dd"); F.year(c); F.month(c)

# Condicional y nulos
F.when(cond, a).otherwise(b); F.coalesce(a, b); c.isNull()

# Agregar
df.groupBy("x").agg(F.sum("y").alias("total")).orderBy(F.desc("total"))
```

**Documentación oficial:** <https://spark.apache.org/docs/latest/api/python/>
