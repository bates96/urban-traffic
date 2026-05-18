import json, time, random, os
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC        = os.getenv("KAFKA_TOPIC",  "urban-traffic-events")

def main():
    producer = None
    print("[PRODUCER] Intentando conectar a Kafka...")
    while not producer:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode()
            )
        except NoBrokersAvailable:
            time.sleep(2)

    sensors = ["MID-CENTRO-01", "MID-NORTE-02", "MID-PERIF-03"]
    print(f"[PRODUCER] Conectado. Enviando datos a {TOPIC}...")
    
    while True:
        for s in sensors:
            data = {
                "sensor_id": s,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "speed": round(random.uniform(15, 85), 2),
                "volume": random.randint(5, 80)
            }
            producer.send(TOPIC, value=data)
        producer.flush()
        print(f"[PRODUCER] Lote de eventos enviado.")
        time.sleep(3)

if __name__ == "__main__":
    main()
