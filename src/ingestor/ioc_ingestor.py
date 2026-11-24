#!/usr/bin/env python3
"""
Ingestor de Indicadores de Compromiso desde URLhaus hacia Apache Kafka.

Responsabilidades:
  1. Descargar el feed de URLs maliciosas de URLhaus (o leer un snapshot local).
  2. Parsear el CSV de forma tolerante a cambios en el orden de columnas.
  3. Normalizar y agregar los indicadores por host.
  4. Publicar en el topic compactado `iocs`, usando el host como clave.
  5. Emitir tombstones (valor nulo) para los hosts que desaparecen del feed.

Uso:
    python -m src.ingestor.ioc_ingestor --once          # una sola pasada
    python -m src.ingestor.ioc_ingestor                 # bucle continuo
    python -m src.ingestor.ioc_ingestor --offline --once
    python -m src.ingestor.ioc_ingestor --once --dry-run
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import signal
import sys
import time
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common import config  # noqa: E402
from src.common.normalize import normalizar_host, normalizar_url  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("ingestor")

# Orden de columnas conocido del feed CSV de URLhaus. Solo se usa como
# respaldo si no se localiza la cabecera comentada dentro del fichero.
COLUMNAS_RESPALDO = [
    "id", "dateadded", "url", "url_status",
    "last_online", "threat", "tags", "urlhaus_link", "reporter",
]

MAX_URLS_POR_HOST = 5  # muestra de URLs que se conserva en cada indicador

_parar = False


def _manejar_senal(signum, frame):
    global _parar
    _parar = True
    log.info("Señal recibida, finalizando tras el ciclo actual...")


# --------------------------------------------------------------------------
# Descarga y parseo del feed
# --------------------------------------------------------------------------

def descargar_feed(offline: bool) -> str:
    """Devuelve el contenido del feed como texto."""
    if offline:
        if not config.SNAPSHOT_OFFLINE.exists():
            raise SystemExit(
                f"ERROR: no existe el snapshot {config.SNAPSHOT_OFFLINE}. "
                "Descárgalo primero en modo online."
            )
        log.info("Modo offline: leyendo %s", config.SNAPSHOT_OFFLINE.name)
        return config.SNAPSHOT_OFFLINE.read_text(encoding="utf-8", errors="replace")

    log.info("Descargando feed de URLhaus...")
    respuesta = requests.get(
        config.URLHAUS_FEED_URL,
        headers={"Auth-Key": config.URLHAUS_AUTH_KEY},
        timeout=60,
    )
    if respuesta.status_code == 401:
        raise SystemExit(
            "ERROR 401: Auth-Key rechazada. Revisa config/.env y comprueba que "
            "guardaste el perfil en https://auth.abuse.ch/"
        )
    respuesta.raise_for_status()

    contenido = respuesta.content
    # Algunos endpoints del feed devuelven un ZIP; se detecta por la firma.
    if contenido[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(contenido)) as z:
            nombre = z.namelist()[0]
            contenido = z.read(nombre)

    texto = contenido.decode("utf-8", errors="replace")

    # Se conserva una copia como respaldo para el modo offline.
    config.SNAPSHOT_OFFLINE.write_text(texto, encoding="utf-8")
    log.info("Feed descargado (%.1f KB) y snapshot actualizado", len(texto) / 1024)
    return texto


def parsear_feed(texto: str) -> list[dict]:
    """
    Parsea el CSV de URLhaus. La cabecera viene como línea comentada con '#',
    por lo que se localiza dinámicamente en lugar de asumir un orden fijo.
    """
    cabecera: list[str] | None = None
    lineas_datos: list[str] = []

    for linea in texto.splitlines():
        if not linea.strip():
            continue
        if linea.startswith("#"):
            candidata = linea.lstrip("#").strip()
            if cabecera is None and "url" in candidata.lower() and "," in candidata:
                cabecera = [c.strip().strip('"') for c in candidata.split(",")]
            continue
        lineas_datos.append(linea)

    if cabecera is None:
        log.warning("No se localizó la cabecera; se usa el orden de columnas de respaldo")
        cabecera = COLUMNAS_RESPALDO
    else:
        log.debug("Cabecera detectada: %s", cabecera)

    registros: list[dict] = []
    lector = csv.reader(lineas_datos, quotechar='"', skipinitialspace=True)
    for fila in lector:
        if len(fila) < 3:
            continue
        registro = dict(zip(cabecera, fila))
        if registro.get("url"):
            registros.append(registro)

    log.info("Registros parseados del feed: %d", len(registros))
    return registros


# --------------------------------------------------------------------------
# Agregación por host
# --------------------------------------------------------------------------

def agregar_por_host(registros: list[dict]) -> dict[str, dict]:
    """
    Agrupa los registros del feed por host normalizado.

    Un mismo host puede alojar decenas de URLs maliciosas. Como la clave del
    topic es el host, se construye un único indicador por host que resume esa
    información y conserva una muestra de URLs para dar contexto al analista.
    """
    agrupado: dict[str, dict] = defaultdict(
        lambda: {
            "urls": [],
            "amenazas": set(),
            "etiquetas": set(),
            "primera_vez": None,
            "ultima_vez": None,
            "activos": 0,
            "total_urls": 0,
            "reporters": set(),
        }
    )

    descartados = 0
    for registro in registros:
        url = registro.get("url", "")
        normalizado = normalizar_host(url)
        if normalizado is None:
            descartados += 1
            continue

        entrada = agrupado[normalizado.host]
        entrada["_host"] = normalizado
        entrada["total_urls"] += 1

        if len(entrada["urls"]) < MAX_URLS_POR_HOST:
            url_norm = normalizar_url(url)
            if url_norm and url_norm not in entrada["urls"]:
                entrada["urls"].append(url_norm)

        amenaza = (registro.get("threat") or "").strip()
        if amenaza:
            entrada["amenazas"].add(amenaza)

        etiquetas = (registro.get("tags") or "").strip()
        if etiquetas and etiquetas.lower() != "none":
            entrada["etiquetas"].update(
                t.strip() for t in etiquetas.split(",")
                if t.strip() and t.strip().lower() != "none"
            )

        reporter = (registro.get("reporter") or "").strip()
        if reporter and reporter.lower() != "none":
            entrada["reporters"].add(reporter)

        if (registro.get("url_status") or "").strip().lower() == "online":
            entrada["activos"] += 1

        fecha = (registro.get("dateadded") or "").strip()
        if fecha:
            if entrada["primera_vez"] is None or fecha < entrada["primera_vez"]:
                entrada["primera_vez"] = fecha
            if entrada["ultima_vez"] is None or fecha > entrada["ultima_vez"]:
                entrada["ultima_vez"] = fecha

        if not entrada.get("referencia"):
            entrada["referencia"] = (registro.get("urlhaus_link") or "").strip()

    if descartados:
        log.warning("Registros descartados por host no normalizable: %d", descartados)

    # Construcción del documento final que se publicará en Kafka
    indicadores: dict[str, dict] = {}
    for host, datos in agrupado.items():
        normalizado = datos["_host"]
        indicadores[host] = {
            "host": host,
            "es_ip": normalizado.es_ip,
            "dominio_registrado": normalizado.dominio_registrado,
            "urls": datos["urls"],
            "total_urls": datos["total_urls"],
            "urls_activas": datos["activos"],
            "amenazas": sorted(datos["amenazas"]),
            "etiquetas": sorted(datos["etiquetas"]),
            "primera_vez": datos["primera_vez"],
            "ultima_vez": datos["ultima_vez"],
            "referencia": datos.get("referencia", ""),
            "reporters": sorted(datos["reporters"])[:3],
            "fuente": "urlhaus",
        }

    log.info("Hosts únicos agregados: %d", len(indicadores))
    return indicadores


def huella(indicador: dict) -> str:
    """Hash estable del contenido, para publicar solo lo que ha cambiado."""
    copia = {k: v for k, v in indicador.items() if k != "ts_publicacion"}
    serializado = json.dumps(copia, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(serializado.encode("utf-8")).hexdigest()[:16]


# --------------------------------------------------------------------------
# Estado local (deduplicación entre ciclos)
# --------------------------------------------------------------------------

def cargar_estado() -> dict[str, str]:
    if config.ESTADO_INGESTOR.exists():
        try:
            return json.loads(config.ESTADO_INGESTOR.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            log.warning("Estado local corrupto; se reconstruye desde cero")
    return {}


def guardar_estado(estado: dict[str, str]) -> None:
    config.ESTADO_INGESTOR.write_text(
        json.dumps(estado, ensure_ascii=False), encoding="utf-8"
    )


# --------------------------------------------------------------------------
# Publicación en Kafka
# --------------------------------------------------------------------------

_errores_entrega = 0


def _callback_entrega(err, msg):
    global _errores_entrega
    if err is not None:
        _errores_entrega += 1
        log.error("Fallo de entrega en %s: %s", msg.topic() if msg else "?", err)


def publicar(productor: Producer, indicadores: dict[str, dict],
             estado: dict[str, str], dry_run: bool
             ) -> tuple[dict[str, int], dict[str, str]]:
    """Publica altas, modificaciones y tombstones. Devuelve estadísticas."""
    stats = {"nuevos": 0, "actualizados": 0, "sin_cambios": 0, "retirados": 0}
    ahora = datetime.now(timezone.utc).isoformat()
    nuevo_estado: dict[str, str] = {}

    for host, indicador in indicadores.items():
        h = huella(indicador)
        nuevo_estado[host] = h

        if estado.get(host) == h:
            stats["sin_cambios"] += 1
            continue

        stats["nuevos" if host not in estado else "actualizados"] += 1
        if dry_run:
            continue

        indicador["ts_publicacion"] = ahora
        productor.produce(
            topic=config.TOPIC_IOCS,
            key=host.encode("utf-8"),
            value=json.dumps(indicador, ensure_ascii=False).encode("utf-8"),
            callback=_callback_entrega,
        )
        productor.poll(0)

    # Tombstones: hosts que estaban publicados y ya no aparecen en el feed.
    # Un mensaje con valor nulo indica a Kafka que debe eliminar esa clave
    # durante la compactación del log.
    for host in estado:
        if host in indicadores:
            continue
        stats["retirados"] += 1
        if dry_run:
            continue
        productor.produce(
            topic=config.TOPIC_IOCS,
            key=host.encode("utf-8"),
            value=None,
            callback=_callback_entrega,
        )
        productor.poll(0)

    if not dry_run:
        pendientes = productor.flush(30)
        if pendientes:
            log.error("Quedaron %d mensajes sin confirmar", pendientes)

    return stats, nuevo_estado


# --------------------------------------------------------------------------
# Ciclo principal
# --------------------------------------------------------------------------

def ejecutar_ciclo(productor: Producer, args) -> None:
    inicio = time.monotonic()

    texto = descargar_feed(args.offline)
    registros = parsear_feed(texto)
    indicadores = agregar_por_host(registros)
    estado = cargar_estado()
    stats, nuevo_estado = publicar(productor, indicadores, estado, args.dry_run)

    if not args.dry_run and _errores_entrega == 0:
        guardar_estado(nuevo_estado)
    elif not args.dry_run:
        log.error("Estado local NO actualizado por errores de entrega; "
                  "el próximo ciclo reintentará las publicaciones pendientes.")

    duracion = time.monotonic() - inicio
    log.info(
        "Ciclo completado en %.2f s | nuevos=%d actualizados=%d "
        "sin_cambios=%d retirados=%d errores=%d",
        duracion, stats["nuevos"], stats["actualizados"],
        stats["sin_cambios"], stats["retirados"], _errores_entrega,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestor de IOCs de URLhaus")
    parser.add_argument("--once", action="store_true",
                        help="ejecuta una sola pasada y termina")
    parser.add_argument("--offline", action="store_true",
                        help="usa el snapshot local en lugar de descargar el feed")
    parser.add_argument("--dry-run", action="store_true",
                        help="no publica en Kafka; solo informa de lo que haría")
    parser.add_argument("--interval", type=int, default=config.FEED_INTERVAL_SECONDS,
                        help="segundos entre ciclos en modo bucle")
    args = parser.parse_args()

    config.validar_configuracion(exigir_auth_key=not args.offline)

    signal.signal(signal.SIGINT, _manejar_senal)
    signal.signal(signal.SIGTERM, _manejar_senal)

    productor = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "client.id": "ioc-ingestor",
        "compression.type": "lz4",
        "linger.ms": 20,        # agrupa mensajes: mejora el rendimiento en lotes
        "batch.size": 65536,
        "acks": "all",          # confirmación del broker: prioriza durabilidad
        "enable.idempotence": True,
    })

    if args.once:
        ejecutar_ciclo(productor, args)
        return

    log.info("Modo bucle: un ciclo cada %d s (Ctrl+C para detener)", args.interval)
    while not _parar:
        try:
            ejecutar_ciclo(productor, args)
        except requests.RequestException as exc:
            log.error("Error de red: %s. Se reintentará en el próximo ciclo.", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("Error inesperado en el ciclo: %s", exc)

        for _ in range(args.interval):
            if _parar:
                break
            time.sleep(1)

    log.info("Ingestor detenido.")


if __name__ == "__main__":
    main()