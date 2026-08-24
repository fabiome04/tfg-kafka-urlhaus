"""
Configuración centralizada del proyecto.

Carga las variables desde config/.env y las expone como constantes.
Cualquier componente del sistema importa desde aquí, de modo que un
cambio de configuración no obliga a tocar el código de los scripts.
"""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Raíz del proyecto: este fichero está en src/common/, subimos dos niveles
RAIZ = Path(__file__).resolve().parents[2]

load_dotenv(RAIZ / "config" / ".env")

# --- Kafka -----------------------------------------------------------------
# Se usa 127.0.0.1 en lugar de localhost para evitar que el cliente intente
# primero una conexión IPv6 (::1) que el broker no atiende.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
TOPIC_IOCS = os.getenv("TOPIC_IOCS", "iocs")
TOPIC_EVENTOS = os.getenv("TOPIC_EVENTOS", "eventos")
TOPIC_ALERTAS = os.getenv("TOPIC_ALERTAS", "alertas")

# --- URLhaus ---------------------------------------------------------------
URLHAUS_AUTH_KEY = os.getenv("URLHAUS_AUTH_KEY", "")
URLHAUS_FEED_URL = os.getenv(
    "URLHAUS_FEED_URL", "https://urlhaus.abuse.ch/downloads/csv_recent/"
)
# El proveedor pide no descargar el feed con más frecuencia de 10 minutos.
FEED_INTERVAL_SECONDS = int(os.getenv("FEED_INTERVAL_SECONDS", "900"))

# --- Rutas -----------------------------------------------------------------
DIR_DATOS = RAIZ / "data"
DIR_DOCS = RAIZ / "docs"
SNAPSHOT_OFFLINE = DIR_DATOS / "urlhaus_snapshot.csv"
ESTADO_INGESTOR = DIR_DATOS / "estado_ingestor.json"

DIR_DATOS.mkdir(parents=True, exist_ok=True)


def validar_configuracion(exigir_auth_key: bool = True) -> None:
    """Aborta pronto y con un mensaje claro si falta configuración esencial."""
    if exigir_auth_key and not URLHAUS_AUTH_KEY:
        raise SystemExit(
            "ERROR: URLHAUS_AUTH_KEY no está definida.\n"
            "Genera tu clave en https://auth.abuse.ch/ y añádela a config/.env, "
            "o ejecuta el ingestor con --offline."
        )