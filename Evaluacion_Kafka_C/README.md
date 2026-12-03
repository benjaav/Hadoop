# Evaluación Kafka — Forma C

**Estudiante:** Benjamín Leal Tamayo · **Usuario GitHub:** `benjaav`
**Asignatura:** Big Data · INACAP · 3 de diciembre de 2026

Solución Near Real-Time para medir la saturación de las estaciones Bicing de Barcelona:

**API Citybikes → `productor_citybikes.py` → Kafka (`bicing_saturacion_benjaav`) → Spark Structured Streaming → observaciones JSON → corte analítico Spark → `resultados/indicadores.json` → Google Sheets → Looker Studio**

## Dashboard público (Looker Studio)

https://lookerstudio.google.com/reporting/221e324e-6c7c-4699-86ac-580d42c2ff2f

## Contenido

| Archivo | Descripción |
|---|---|
| `productor_citybikes.py` | Consulta `https://api.citybik.es/gbfs/2/bicing/station_status.json` cada `INTERVALO` segundos y publica cada estación como un mensaje JSON independiente, con `station_id` como clave. Imprime la partición y el offset confirmados por Kafka. |
| `procesamiento_spark.py` | Modo `streaming`: `readStream` desde Kafka con esquema explícito y checkpoint propio; guarda cada micro-lote como JSON y muestra los indicadores. Modo `indicadores`: corte analítico por lotes que genera el JSON final. |
| `resultados/indicadores.json` | Archivo JSON original generado por Spark. |
| `evidencias/kafka.png` | Tópico con 3 particiones y replicación 1, confirmaciones de partición/offset y offsets del tópico. |
| `evidencias/spark.png` | Micro-lotes de Structured Streaming y el cálculo analítico posterior. |

## Entorno

- Instancia AWS EC2 (Ubuntu) con la infraestructura Docker del repositorio: contenedores `kafka` y `spark-master` (Spark 2.4.0, Scala 2.11).
- Conector: `org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0`.
- Productor en el anfitrión con un entorno virtual Python (`requests`, `kafka-python`). El entorno virtual no se incluye en el repositorio.

## Ejecución

1. Crear el tópico (3 particiones, replicación 1):

   ```bash
   sudo docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
     --topic bicing_saturacion_benjaav --partitions 3 --replication-factor 1
   sudo docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic bicing_saturacion_benjaav
   ```

2. Iniciar Spark Structured Streaming (terminal 1):

   ```bash
   sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
   sudo docker exec -it -e PYSPARK_PYTHON=python3 -e MAX_OFFSETS=1000 spark-master bash -lc \
     '/spark/bin/spark-submit --master local[1] --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming 2>&1 | grep -E "STREAMING|Error|Exception"'
   ```

   `MAX_OFFSETS` limita los mensajes leídos por micro-lote (`maxOffsetsPerTrigger`); el `grep` solo oculta los mensajes informativos de Spark.

3. Ejecutar el productor (terminal 2, con el entorno virtual activado). `INTERVALO` define los segundos entre consultas e `ITERACIONES` la cantidad de consultas (0 = sin límite):

   ```bash
   ITERACIONES=3 INTERVALO=60 python productor_citybikes.py
   ```

4. Detener el streaming con Ctrl+C y generar el corte analítico:

   ```bash
   sudo docker exec -it -e PYSPARK_PYTHON=python3 spark-master bash -lc \
     '/spark/bin/spark-submit --master local[1] /tmp/procesamiento_spark.py indicadores 2>&1 | grep -E "BATCH|Error|Exception"'
   sudo docker cp spark-master:/tmp/bicing_benjaav/. /tmp/bicing_out/
   cp /tmp/bicing_out/indicadores_json/part-*.json resultados/indicadores.json
   ```

   Spark también genera `indicadores_csv` y `comparacion_csv`, que se importan manualmente a Google Sheets.

## Resultados del corte analítico publicado

Corte del 3 de diciembre de 2026, `fecha_calculo` 19:09:49 (America/Santiago), calculado sobre 2735 observaciones capturadas por el streaming (offsets finales del tópico: partición 0 → 800, partición 1 → 880, partición 2 → 1055).
Los valores están en `resultados/indicadores.json`, que es el archivo original generado por Spark.

## Decisiones técnicas

- **Esquema explícito** en Spark: `station_id` (string), `num_bikes_available`, `num_docks_available` (int), `last_reported`, `fecha_consulta` (long). Se conservan además la partición y el offset de Kafka.
- **Checkpoint propio:** `/tmp/checkpoint_bicing_saturacion_benjaav`, distinto del usado en las prácticas.
- **Observaciones repetidas:** una estación aparece en cada consulta. Para los indicadores se conserva solo su observación más reciente según `last_reported` (`row_number` sobre una ventana por `station_id`). Si dos reportes tienen la misma marca temporal, se conserva el de mayor offset de Kafka; como `station_id` es la clave, una estación siempre va a la misma partición, por lo que el criterio es consistente.
- **Indicadores** (calculados en Spark, no en Sheets ni Looker):
  - Estaciones sin espacios libres: observación más reciente con `num_docks_available = 0`.
  - Porcentaje = estaciones sin espacios libres / total de estaciones analizadas × 100, redondeado a 2 decimales.
  - Si no hay estaciones analizadas, el porcentaje queda nulo y `estado` = `SIN_ESTACIONES_ANALIZADAS`.
- **Marca temporal:** `fecha_calculo` es la hora del procesamiento en Spark (zona `America/Santiago`); `ultimo_reporte_estaciones` es el `last_reported` más reciente considerado.
- El corte por lotes se calcula a partir de las observaciones capturadas por el streaming; no reemplaza la ejecución streaming.
