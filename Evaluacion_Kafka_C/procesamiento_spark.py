# -*- coding: utf-8 -*-
# Evaluación Kafka - Forma C
# Procesamiento Spark de las observaciones de estaciones Bicing publicadas en Kafka.
#
# Dos modos de ejecución (dentro del contenedor spark-master):
#
#   streaming   -> Spark Structured Streaming (readStream) consume el tópico,
#                  interpreta el JSON con un esquema explícito, guarda cada
#                  micro-lote como archivos JSON y muestra los indicadores
#                  acumulados después de cada micro-lote.
#   indicadores -> corte analítico por lotes: lee las observaciones capturadas
#                  por el streaming, calcula los indicadores y escribe el JSON final.
#
#   /spark/bin/spark-submit --master "local[1]" \
#     --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
#     /tmp/procesamiento_spark.py streaming
#   /spark/bin/spark-submit --master "local[1]" /tmp/procesamiento_spark.py indicadores
import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, from_json, row_number, count, sum as sum_, when, lit, round as round_,
    current_timestamp, date_format, max as max_, min as min_, from_unixtime
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_benjaav")
BASE = os.getenv("BICING_BASE", "/tmp/bicing_benjaav")
OBSERVACIONES = BASE + "/observaciones"
INDICADORES = BASE + "/indicadores_json"
INDICADORES_CSV = BASE + "/indicadores_csv"
COMPARACION_CSV = BASE + "/comparacion_csv"
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/checkpoint_bicing_saturacion_benjaav")
ZONA = "America/Santiago"

# Esquema explícito del mensaje publicado por productor_citybikes.py
ESQUEMA_MENSAJE = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("fecha_consulta", LongType())
])

# Esquema de las observaciones guardadas (mensaje + metadatos de Kafka)
ESQUEMA_OBSERVACION = StructType(ESQUEMA_MENSAJE.fields + [
    StructField("particion", IntegerType()),
    StructField("offset", LongType())
])


def crear_sesion(nombre):
    spark = (SparkSession.builder.master("local[1]")
             .appName(nombre).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", ZONA)
    return spark


def observacion_mas_reciente(observaciones):
    # Una fila por estación: la de mayor last_reported. Si dos reportes tienen la
    # misma marca temporal, se conserva la última publicada en Kafka (mayor offset;
    # una misma clave siempre va a la misma partición), de forma consistente.
    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(), col("offset").desc())
    return (observaciones
            .filter(col("station_id").isNotNull() & col("num_docks_available").isNotNull()
                    & col("last_reported").isNotNull())
            .withColumn("orden", row_number().over(ventana))
            .filter(col("orden") == 1)
            .drop("orden"))


def calcular_indicadores(observaciones):
    recientes = observacion_mas_reciente(observaciones)
    total = count(lit(1))
    sin_espacios = sum_(when(col("num_docks_available") == 0, 1).otherwise(0))
    con_espacios = sum_(when(col("num_docks_available") > 0, 1).otherwise(0))
    resumen = recientes.agg(
        total.alias("total_estaciones"),
        sin_espacios.alias("estaciones_sin_espacios_libres"),
        con_espacios.alias("estaciones_con_espacios_libres"),
        max_("last_reported").alias("ultimo_reporte"))
    # Sin estaciones analizadas no se informa un porcentaje numérico (queda nulo)
    return resumen.select(
        date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss").alias("fecha_calculo"),
        col("total_estaciones").cast("long").alias("total_estaciones"),
        when(col("total_estaciones") > 0, col("estaciones_sin_espacios_libres"))
            .otherwise(lit(0)).cast("long").alias("estaciones_sin_espacios_libres"),
        when(col("total_estaciones") > 0, col("estaciones_con_espacios_libres"))
            .otherwise(lit(0)).cast("long").alias("estaciones_con_espacios_libres"),
        when(col("total_estaciones") > 0,
             round_(col("estaciones_sin_espacios_libres") * 100.0 / col("total_estaciones"), 2))
            .alias("porcentaje_estaciones_sin_espacios_libres"),
        when(col("total_estaciones") > 0, lit("OK")).otherwise(lit("SIN_ESTACIONES_ANALIZADAS"))
            .alias("estado"),
        date_format(from_unixtime(col("ultimo_reporte")), "yyyy-MM-dd HH:mm:ss")
            .alias("ultimo_reporte_estaciones"),
        lit(ZONA).alias("zona_horaria"))


def imprimir_indicadores(prefijo, indicadores):
    # Muestra los indicadores en líneas cortas para que se lean completos en la terminal
    f = indicadores.first()
    porcentaje = f["porcentaje_estaciones_sin_espacios_libres"]
    print("%s fecha_calculo=%s | total_estaciones=%s | ultimo_reporte=%s"
          % (prefijo, f["fecha_calculo"], f["total_estaciones"], f["ultimo_reporte_estaciones"]))
    print("%s estaciones_sin_espacios_libres=%s | estaciones_con_espacios_libres=%s"
          % (prefijo, f["estaciones_sin_espacios_libres"], f["estaciones_con_espacios_libres"]))
    print("%s porcentaje_estaciones_sin_espacios_libres=%s | estado=%s"
          % (prefijo, "%.2f %%" % porcentaje if porcentaje is not None else "no aplica",
             f["estado"]))


def modo_streaming():
    spark = crear_sesion("Bicing_Saturacion_Streaming_benjaav")

    entrada = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", int(os.getenv("MAX_OFFSETS", "700")))
               .load())

    observaciones = (entrada
                     .select(from_json(col("value").cast("string"), ESQUEMA_MENSAJE).alias("e"),
                             col("partition").alias("particion"),
                             col("offset"))
                     .select("e.*", "particion", "offset"))

    def procesar_lote(lote, numero):
        lote = lote.persist()
        cantidad = lote.count()
        print("\n===== [STREAMING] Micro-lote %d | registros recibidos desde Kafka: %d ====="
              % (numero, cantidad))
        if cantidad == 0:
            lote.unpersist()
            return
        rangos = (lote.groupBy("particion")
                  .agg(count(lit(1)).alias("n"), min_("offset").alias("desde"),
                       max_("offset").alias("hasta"))
                  .orderBy("particion").collect())
        print("[STREAMING] " + " | ".join("particion %d: offsets %d-%d (%d)"
                                           % (r["particion"], r["desde"], r["hasta"], r["n"])
                                           for r in rangos))
        lote.write.mode("append").json(OBSERVACIONES)
        lote.unpersist()
        acumulado = spark.read.schema(ESQUEMA_OBSERVACION).json(OBSERVACIONES)
        print("[STREAMING] observaciones acumuladas=%d | estaciones distintas=%d "
              "(por estacion se usa la observacion mas reciente)"
              % (acumulado.count(), acumulado.select("station_id").distinct().count()))
        imprimir_indicadores("[STREAMING]", calcular_indicadores(acumulado))

    consulta = (observaciones.writeStream
                .foreachBatch(procesar_lote)
                .outputMode("append")
                .option("checkpointLocation", CHECKPOINT)
                .start())
    try:
        consulta.awaitTermination()
    finally:
        if consulta.isActive:
            consulta.stop()
        spark.stop()


def modo_indicadores():
    spark = crear_sesion("Bicing_Saturacion_Indicadores_benjaav")
    observaciones = spark.read.schema(ESQUEMA_OBSERVACION).json(OBSERVACIONES)
    print("\n===== [BATCH] Corte analitico con las observaciones capturadas por el streaming =====")
    print("[BATCH] observaciones capturadas=%d | estaciones distintas=%d"
          % (observaciones.count(), observaciones.select("station_id").distinct().count()))

    indicadores = calcular_indicadores(observaciones).cache()
    imprimir_indicadores("[BATCH]", indicadores)

    indicadores.coalesce(1).write.mode("overwrite").json(INDICADORES)
    indicadores.coalesce(1).write.mode("overwrite").option("header", "true").csv(INDICADORES_CSV)

    fila = indicadores.first()
    comparacion = spark.createDataFrame(
        [("Sin espacios libres", int(fila["estaciones_sin_espacios_libres"])),
         ("Con espacios libres", int(fila["estaciones_con_espacios_libres"]))],
        ["categoria", "cantidad_estaciones"])
    comparacion.coalesce(1).write.mode("overwrite").option("header", "true").csv(COMPARACION_CSV)

    print("[BATCH] JSON generado en", INDICADORES)
    print("[BATCH] CSV para Google Sheets en", INDICADORES_CSV, "y", COMPARACION_CSV)
    spark.stop()


if __name__ == "__main__":
    modo = sys.argv[1] if len(sys.argv) > 1 else "streaming"
    if modo == "streaming":
        modo_streaming()
    elif modo == "indicadores":
        modo_indicadores()
    else:
        print("Modo no reconocido. Use: streaming | indicadores")
        sys.exit(1)
