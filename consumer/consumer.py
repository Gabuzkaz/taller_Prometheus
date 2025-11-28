from kafka import KafkaConsumer
# from influxdb_client import InfluxDBClient, Point, WritePrecision | NO SE USA (INFLUXDB)
# from influxdb_client.client.write_api import SYNCHRONOUS          | NO SE USA (INFLUXDB)
import json
import socket, time

# USO DE PROMETHEUS #
from prometheus_client import start_http_server, Gauge, Counter


# --- Configuración de Kafka ---
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "iot.sensores"

# --- Espera activa para Kafka ---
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

wait_for("kafka", 9092)

# --- MÉTRICAS PROMETHEUS ---
# Contador global
mensajes_totales = Counter(
    "iot_mensajes_totales",
    "Cantidad total de mensajes recibidos"
)

# Gauges por sensor (con labels)
temperatura_gauge = Gauge(
    "iot_temperatura",
    "Temperatura del sensor",
    ["sensor_id"]
)

humedad_gauge = Gauge(
    "iot_humedad",
    "Humedad del sensor",
    ["sensor_id"]
)

# --- Servidor de métricas ---
start_http_server(8000)
print("[PROMETHEUS] Servidor de métricas en http://consumer:8000/metrics")

# --- Consumer Kafka ---
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id="iot-consumer-group"
)

print("[CONSUMER] Esperando mensajes...")

# --- Bucle principal ---
for message in consumer:
    data = message.value
    print(f"[CONSUMER] Mensaje recibido: {data}")

    sensor_id = data.get("sensor_id", "unknown")
    temperatura = float(data.get("temperatura", 0.0))
    humedad = float(data.get("humedad", 0.0))

    # Incrementar contador global
    mensajes_totales.inc()

    # Actualizar valores por sensor
    temperatura_gauge.labels(sensor_id=sensor_id).set(temperatura)
    humedad_gauge.labels(sensor_id=sensor_id).set(humedad)

    print(f"[PROMETHEUS] Guardado sensor={sensor_id}, temp={temperatura}, hum={humedad}")



# ============================================================
#     INFLUXDB — YA NO SE USA (comentado, como pediste)
# ============================================================

"""
# --- Configuración de InfluxDB 2.x ---
INFLUX_URL = "http://influxdb:8086"
INFLUX_TOKEN = "admin-token"
INFLUX_ORG = "iot-org"
INFLUX_BUCKET = "iot-data"

# --- Conexión con InfluxDB ---
client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = client.write_api(write_options=SYNCHRONOUS)
"""




    # ============================================================
    #           INSERCIÓN EN INFLUXDB — YA NO SE USA
    # ============================================================
"""
    try:
        point = (
            Point("iot_data")
            .tag("sensor_id", data.get("sensor_id", "unknown"))
            .field("temperatura", float(data.get("temperatura", 0.0)))
            .field("humedad", float(data.get("humedad", 0.0)))
            .time(data.get("timestamp"), WritePrecision.S)
        )

        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
        print("[CONSUMER] Datos insertados correctamente en InfluxDB 2.7.")

    except Exception as e:
        print(f"[ERROR] Fallo al insertar en InfluxDB: {e}")
"""
    # ============================================================
