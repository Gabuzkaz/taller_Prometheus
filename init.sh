#!/bin/bash
# ESTE ARCHIVO YA NO SE UTILIZA AL MOMENTO DE INICIALIZAR EL CONTENEDOR

# ==============================================================
# Script de inicialización para InfluxDB 2.7 en entorno Docker
# Crea usuario administrador, organización, bucket y token
# ==============================================================

echo "Esperando a que InfluxDB inicie..."
sleep 10  # Espera unos segundos para asegurar que el servicio esté listo

# --- Variables de entorno por defecto ---
INFLUX_HOST="http://influxdb:8086"
INFLUX_ORG=${INFLUX_ORG:-"iot-org"}
INFLUX_BUCKET=${INFLUX_BUCKET:-"iot-data"}
INFLUX_USER=${INFLUX_USER:-"admin"}
INFLUX_PASSWORD=${INFLUX_PASSWORD:-"admin123"}
INFLUX_TOKEN=${INFLUX_TOKEN:-"admin-token"}

# --- Inicialización de InfluxDB ---
echo "Inicializando InfluxDB..."
influx setup \
  --host $INFLUX_HOST \
  --org $INFLUX_ORG \
  --bucket $INFLUX_BUCKET \
  --username $INFLUX_USER \
  --password $INFLUX_PASSWORD \
  --token $INFLUX_TOKEN \
  --force

# --- Verificación ---
echo "Configuración completada."
echo "Organización: $INFLUX_ORG"
echo "Bucket: $INFLUX_BUCKET"
echo "Usuario administrador: $INFLUX_USER"
echo "Token generado: $INFLUX_TOKEN"
