import json, os, time
from datetime import datetime, timezone
from kafka import KafkaConsumer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC        = os.getenv("KAFKA_TOPIC",  "urban-traffic-events")
INFLUX_URL   = os.getenv("INFLUX_URL",   "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG   = os.getenv("INFLUX_ORG")
INFLUX_BUCKET= os.getenv("INFLUX_BUCKET")

def main():
    consumer = None
    print("[CONSUMER] Intentando conectar a Kafka...")
    while not consumer:
        try:
            consumer = KafkaConsumer(
                TOPIC, 
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda m: json.loads(m.decode())
            )
        except:
            time.sleep(2)

    client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_api = client.write_api(write_options=SYNCHRONOUS)

    print("[CONSUMER] Conectado. Escuchando eventos en tiempo real...")
    for msg in consumer:
        try:
            event = msg.value
            
            # Extracción segura de variables
            sensor_id = event.get("sensor_id", "UNKNOWN")
            speed = event.get("speed", 0.0)
            volume = event.get("volume", 0)

            point = (Point("traffic")
                     .tag("sensor_id", sensor_id)
                     .field("speed", float(speed))
                     .field("volume", int(volume))
                     .time(datetime.now(timezone.utc), WritePrecision.NS))
            
            write_api.write(INFLUX_BUCKET, INFLUX_ORG, point)
            print(f"[CONSUMER] Métricas almacenadas para: {sensor_id}")
            
        except Exception as e:
            print(f"[CONSUMER] Error procesando evento: {e}")

if __name__ == "__main__":
    main()
