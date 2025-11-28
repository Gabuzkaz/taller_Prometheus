import json
import random
import socket, time
from kafka import KafkaProducer

# --- Configuración del broker Kafka ---
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "iot.sensores"




# --- Bloques de espera para conectarse ---
def wait_for(host, port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection((host, port), timeout=3):
                print(f"[INFO] Conexión establecida con {host}:{port}")
                return
        except OSError:
            print(f"[INFO] Esperando a que {host}:{port} esté disponible...")
            time.sleep(2)
    raise RuntimeError(f"No se pudo conectar a {host}:{port} en {timeout}s")

# Agregar antes de KafkaProducer o KafkaConsumer:
wait_for("kafka", 9092)





# --- Inicializar el productor ---
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


print(f"[PRODUCER] Conectado a Kafka en {KAFKA_BROKER}. Enviando datos al topic '{KAFKA_TOPIC}'...")

# --- Bucle infinito: simula sensores IoT ---
while True:
    lectura = {
        "sensor_id": f"sensor_{random.randint(1, 5)}",
        "temperatura": round(random.uniform(18.0, 32.0), 2),
        "humedad": round(random.uniform(30.0, 70.0), 2),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    }

    producer.send(KAFKA_TOPIC, value=lectura)
    producer.flush()

    print(f"[PRODUCER] Enviado: {lectura}")
    time.sleep(3)



    







