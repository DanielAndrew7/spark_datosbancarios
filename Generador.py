
import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers=['localhost:9092'],
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

print("Iniciando simulador de transacciones...")
while True:
    data = {
        "id": random.randint(1000, 9999),
        "monto": round(random.uniform(1.0, 5000.0), 2),
        "tipo": random.choice(["compra", "retiro", "transferencia"])
    }
    producer.send('transacciones', data)
    print(f"Enviado a Kafka: {data}")
    time.sleep(1) # Envía una transacción por segundo
