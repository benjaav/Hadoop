# -*- coding: utf-8 -*-
# Evaluación Kafka - Forma C
# Productor: consulta periódicamente la API Citybikes (Bicing Barcelona) y
# publica cada estación como un mensaje JSON independiente en Kafka,
# usando station_id como clave del mensaje.
#
# Ejecución (en el anfitrión, con el entorno virtual activado):
#   python productor_citybikes.py
# Variables opcionales:
#   KAFKA_TOPIC   tópico de destino (por defecto bicing_saturacion_benjaav)
#   INTERVALO     segundos entre consultas (por defecto 60)
#   ITERACIONES   cantidad de consultas; 0 = sin límite (por defecto 0)
import json
import os
import time
from datetime import datetime

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_benjaav")
INTERVALO = int(os.getenv("INTERVALO", "60"))
ITERACIONES = int(os.getenv("ITERACIONES", "0"))


def consultar_api():
    respuesta = requests.get(URL, timeout=30)
    respuesta.raise_for_status()
    datos = respuesta.json()
    estaciones = (datos.get("data") or {}).get("stations", [])
    return datos.get("last_updated"), estaciones


def publicar(productor, numero_consulta):
    last_updated, estaciones = consultar_api()
    hora = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    print("\n=== Consulta %d | %s | estaciones obtenidas desde Citybikes: %d ==="
          % (numero_consulta, hora, len(estaciones)))

    envios = []
    for estacion in estaciones:
        station_id = estacion.get("station_id")
        if not station_id:
            continue
        registro = {
            "station_id": str(station_id),
            "num_bikes_available": estacion.get("num_bikes_available"),
            "num_docks_available": estacion.get("num_docks_available"),
            "last_reported": estacion.get("last_reported"),
            "fecha_consulta": last_updated
        }
        futuro = productor.send(TOPICO, key=registro["station_id"], value=registro)
        envios.append((registro, futuro))
    productor.flush()

    # Confirmación de Kafka para cada mensaje: partición y offset asignados
    offsets = {}
    for i, (registro, futuro) in enumerate(envios):
        meta = futuro.get(timeout=30)
        rango = offsets.setdefault(meta.partition, [meta.offset, meta.offset, 0])
        rango[0] = min(rango[0], meta.offset)
        rango[1] = max(rango[1], meta.offset)
        rango[2] += 1
        if i < 5:
            print("Publicado: %s | docks_libres=%s | particion=%d | offset=%d"
                  % (registro["station_id"], registro["num_docks_available"],
                     meta.partition, meta.offset))
    for particion in sorted(offsets):
        desde, hasta, cantidad = offsets[particion]
        print("Particion %d: %d mensajes confirmados (offsets %d a %d)"
              % (particion, cantidad, desde, hasta))
    print("Total publicado en %s: %d" % (TOPICO, len(envios)))


def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor, ensure_ascii=False).encode("utf-8"),
        acks="all"
    )
    numero = 0
    try:
        while True:
            numero += 1
            try:
                publicar(productor, numero)
            except requests.RequestException as error:
                print("Error al consultar la API:", error)
            if ITERACIONES and numero >= ITERACIONES:
                break
            time.sleep(INTERVALO)
    except KeyboardInterrupt:
        print("\nProductor detenido por el usuario.")
    finally:
        productor.flush()
        productor.close()


if __name__ == "__main__":
    main()
