#!/usr/bin/env python3
"""
Motor de enriquecimiento y correlación en tiempo real.

Es el componente central del sistema. Consume el flujo de eventos de red,
evalúa cada uno contra el estado de indicadores de compromiso y publica una
alerta enriquecida cuando detecta coincidencia.

ARQUITECTURA INTERNA
--------------------
Dos hilos de ejecución:

  - Hilo principal: consume `eventos`, correlaciona y publica en `alertas`.
  - Hilo secundario: sigue el topic `iocs` e incorpora al estado en memoria
    las actualizaciones que publique el ingestor, sin detener el
    procesamiento.

CORRELACIÓN EN TRES NIVELES
---------------------------
Los niveles se evalúan en orden decreciente de especificidad y la evaluación
se detiene en la primera coincidencia, de modo que la alerta refleje siempre
el criterio más específico aplicable:

  L3  URL normalizada completa       -> máxima confianza
  L2  host exacto, o dominio registrable
  L1  dirección IP de destino

INSTRUMENTACIÓN
---------------
Cada alerta incorpora dos latencias medidas en microsegundos:

  - Latencia de correlación: desde que el evento es entregado por el cliente
    de Kafka hasta que la alerta queda construida. Mide el algoritmo.
  - Latencia extremo a extremo: desde que el evento fue generado hasta que la
    alerta queda construida. Incluye publicación, tránsito por el broker y
    consumo, y es la magnitud relevante desde el punto de vista operativo.

Uso:
    python -m src.engine.enrichment_engine
    python -m src.engine.enrichment_engine --from-beginning --duracion 60
    python -m src.engine.enrichment_engine --salida docs/resultados/motor.json
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import statistics
import sys
import time
from array import array
from pathlib import Path

from confluent_kafka import Consumer, Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common import config  # noqa: E402
from src.common.estado_iocs import EstadoIocs, SeguidorIocs  # noqa: E402
from src.common.normalize import normalizar_host, normalizar_url  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("motor")

# Puntuación base por nivel de coincidencia. Refleja la confianza asociada a
# cada criterio: una URL exacta identifica el recurso malicioso concreto,
# mientras que una dirección IP puede corresponder a alojamiento compartido.
SEVERIDAD_BASE = {"L3": 70, "L2": 55, "L1": 40}

UMBRALES = [(80, "CRITICA"), (60, "ALTA"), (40, "MEDIA"), (0, "BAJA")]

_parar = False


def _manejar_senal(signum, frame):
    global _parar
    _parar = True
    log.info("Señal recibida, finalizando...")


# --------------------------------------------------------------------------
# Correlación
# --------------------------------------------------------------------------

def correlacionar(evento: dict, estado: EstadoIocs) -> tuple[dict, str, str] | None:
    """
    Evalúa el evento contra el estado de indicadores.

    Devuelve una tupla (indicador, nivel, criterio) con la coincidencia más
    específica encontrada, o None si el evento no coincide con ningún
    indicador.
    """
    # --- Nivel 3: URL exacta -------------------------------------------
    url = evento.get("url")
    if url:
        url_norm = normalizar_url(url)
        if url_norm:
            indicador = estado.por_url.get(url_norm)
            if indicador is not None:
                return indicador, "L3", "url_exacta"

    # --- Nivel 2: host exacto o dominio registrable ---------------------
    host = evento.get("host")
    if host:
        normalizado = normalizar_host(host)
        if normalizado:
            indicador = estado.por_host.get(normalizado.host)
            if indicador is not None:
                return indicador, "L2", "host_exacto"

            dominio = normalizado.dominio_registrado
            if dominio:
                indicador = estado.por_dominio.get(dominio)
                if indicador is not None:
                    return indicador, "L2", "dominio_registrable"

    # --- Nivel 1: dirección IP de destino -------------------------------
    dst_ip = evento.get("dst_ip")
    if dst_ip:
        indicador = estado.por_host.get(dst_ip)
        if indicador is not None:
            return indicador, "L1", "ip_destino"

    return None


def calcular_severidad(indicador: dict, nivel: str, evento: dict) -> tuple[int, str]:
    """
    Puntúa la alerta de 0 a 100 y le asigna una clasificación.

    La puntuación combina la confianza del criterio de coincidencia con dos
    factores contextuales: la actividad actual de la infraestructura y la
    resolución que aplicó el dispositivo de red.
    """
    puntuacion = SEVERIDAD_BASE.get(nivel, 40)


  

    # Infraestructura con recursos activos: amenaza vigente, no histórica.
    if indicador.get("urls_activas", 0) > 0:
        puntuacion += 20
    else:
        puntuacion -= 15

    # Volumen entrante elevado: posible descarga efectivamente completada.
    if evento.get("bytes_in", 0) > 100_000:
        puntuacion += 10

    # El dispositivo ya bloqueó la conexión: el riesgo residual es menor,
    # si bien el intento sigue siendo indicio de compromiso del origen.
    if evento.get("action") == "DENY":
        puntuacion -= 15

    puntuacion = max(0, min(100, puntuacion))

    for umbral, etiqueta in UMBRALES:
        if puntuacion >= umbral:
            return puntuacion, etiqueta
    return puntuacion, "BAJA"


def construir_alerta(evento: dict, indicador: dict, nivel: str,
                     criterio: str, ts_ingesta: int) -> dict:
    """Compone el mensaje de alerta enriquecido."""
    ts_alerta = time.time_ns()
    severidad, clasificacion = calcular_severidad(indicador, nivel, evento)

    return {
        "alert_id": f"a-{evento['event_id'][2:]}",
        "event_id": evento["event_id"],
        "run_id": evento.get("run_id"),
        "ts_event": evento["ts_event"],
        "ts_ingesta": ts_ingesta,
        "ts_alerta": ts_alerta,
        "latencia_correlacion_us": (ts_alerta - ts_ingesta) // 1000,
        "latencia_transporte_us": (ts_ingesta - evento["ts_event"]) // 1000,
        "latencia_e2e_us": (ts_alerta - evento["ts_event"]) // 1000,
        "nivel": nivel,
        "criterio": criterio,
        "severidad": severidad,
        "clasificacion": clasificacion,
        "source": evento.get("source"),
        "src_ip": evento.get("src_ip"),
        "dst_ip": evento.get("dst_ip"),
        "dst_port": evento.get("dst_port"),
        "host": evento.get("host"),
        "url": evento.get("url"),
        "action": evento.get("action"),
        "bytes_in": evento.get("bytes_in"),
        "ioc": {
            "host": indicador.get("host"),
            "es_ip": indicador.get("es_ip"),
            "dominio_registrado": indicador.get("dominio_registrado"),
            "total_urls": indicador.get("total_urls"),
            "urls_activas": indicador.get("urls_activas"),
            "etiquetas": indicador.get("etiquetas", [])[:8],
            "referencia": indicador.get("referencia"),
            "fuente": indicador.get("fuente"),
        },
        # Se propaga sin consultarlo: permite reunir alerta y evento en la
        # fase de evaluación sin recurrir a un mecanismo adicional.
        "ground_truth": evento.get("ground_truth"),
    }


# --------------------------------------------------------------------------
# Bucle principal
# --------------------------------------------------------------------------

_errores_entrega = 0


def _callback(err, msg):
    global _errores_entrega
    if err is not None:
        _errores_entrega += 1


def ejecutar(consumidor: Consumer, productor: Producer,
             seguidor: SeguidorIocs, args) -> dict:
    estado = seguidor.estado

    # Arrays compactos de 64 bits para métricas de latencia
    lat_corr = array("q")
    lat_trans = array("q")
    lat_e2e = array("q")

    stats = {
        "eventos": 0, "alertas": 0, "sin_coincidencia": 0,
        "malformados": 0,
        "L1": 0, "L2": 0, "L3": 0,
        "host_exacto": 0, "dominio_registrable": 0,
        "url_exacta": 0, "ip_destino": 0,
        "CRITICA": 0, "ALTA": 0, "MEDIA": 0, "BAJA": 0,
    }

    inicio = time.perf_counter()
    inicio_muestreo = inicio + args.calentamiento
    fin = inicio + args.duracion if args.duracion else None
    ultimo_informe = inicio
    eventos_previos = 0
    ultimo_evento = inicio

    # Control de la ventana temporal activa de procesamiento
    ts_primer_evento = None
    ts_ultimo_evento = None

    log.info("Procesando eventos (Ctrl+C para detener)...")

    primer_evento = None
    

    while not _parar:
        ahora = time.perf_counter()
        if fin and ahora >= fin:
            break
        if args.inactividad and stats["eventos"] and \
                (ahora - ultimo_evento) > args.inactividad:
            log.info("Sin eventos durante %.0f s: se finaliza.", args.inactividad)
            break

        mensajes = consumidor.consume(num_messages=args.lote, timeout=0.2)
        if not mensajes:
            continue

        for mensaje in mensajes:
            if mensaje.error():
                continue

            ts_ingesta = time.time_ns()
            try:
                evento = json.loads(mensaje.value())
            except (json.JSONDecodeError, TypeError):
                stats["malformados"] += 1
                continue

            # Marca temporal del período de tráfico activo
            ahora_perf = time.perf_counter()
            if ts_primer_evento is None:
                ts_primer_evento = ahora_perf
            ts_ultimo_evento = ahora_perf

            stats["eventos"] += 1

            if primer_evento is None:
                primer_evento = time.perf_counter()
            
            resultado = correlacionar(evento, estado)
            if resultado is None:
                stats["sin_coincidencia"] += 1
                continue

            indicador, nivel, criterio = resultado
            alerta = construir_alerta(evento, indicador, nivel, criterio, ts_ingesta)

            stats["alertas"] += 1
            stats[nivel] += 1
            stats[criterio] += 1
            stats[alerta["clasificacion"]] += 1
            if primer_evento is not None and \
                    time.perf_counter() >= primer_evento + args.calentamiento:
                lat_corr.append(alerta["latencia_correlacion_us"])
                lat_trans.append(alerta["latencia_transporte_us"])
                lat_e2e.append(alerta["latencia_e2e_us"])

            try:
                productor.produce(
                    topic=config.TOPIC_ALERTAS,
                    key=alerta["src_ip"].encode("utf-8"),
                    value=json.dumps(alerta, ensure_ascii=False).encode("utf-8"),
                    callback=_callback,
                )
            except BufferError:
                productor.poll(0.1)

        ultimo_evento = time.perf_counter()
        productor.poll(0)

        if ultimo_evento - ultimo_informe >= 5.0:
            transcurrido = ultimo_evento - ultimo_informe
            tasa = (stats["eventos"] - eventos_previos) / transcurrido
            log.info("  %7d eventos | %5d alertas | %7.0f EPS | estado: %d IOCs",
                     stats["eventos"], stats["alertas"], tasa, len(estado))
            ultimo_informe = ultimo_evento
            eventos_previos = stats["eventos"]

    productor.flush(30)
    duracion_total = time.perf_counter() - inicio
    duracion_activa = (ts_ultimo_evento - ts_primer_evento) if (ts_primer_evento and ts_ultimo_evento) else duracion_total

    stats["segundos"] = duracion_total
    stats["segundos_activo"] = duracion_activa
    stats["eps"] = stats["eventos"] / max(duracion_total, 1e-9)
    stats["eps_activo"] = stats["eventos"] / max(duracion_activa, 1e-9)
    stats["errores_entrega"] = _errores_entrega
    stats["actualizaciones_ioc"] = seguidor.actualizaciones
    stats["latencia_correlacion_us"] = _percentiles(lat_corr)
    stats["latencia_transporte_us"] = _percentiles(lat_trans)
    stats["latencia_e2e_us"] = _percentiles(lat_e2e)
    if primer_evento:
        stats["segundos_activos"] = max(ultimo_evento - primer_evento, 1e-9)
        stats["eps_activo"] = stats["eventos"] / stats["segundos_activos"]
    else:
        stats["segundos_activos"] = 0
        stats["eps_activo"] = 0

    return stats

def _percentiles(muestras: array) -> dict:
    if not muestras:
        return {}
    ordenadas = sorted(muestras)
    n = len(ordenadas)

    def p(q: float) -> int:
        indice = min(n - 1, int(q * n))
        return ordenadas[indice]

    return {
        "n": n,
        "min": ordenadas[0],
        "p50": p(0.50),
        "p90": p(0.90),
        "p95": p(0.95),
        "p99": p(0.99),
        "max": ordenadas[-1],
        "media": round(statistics.fmean(ordenadas), 1),
    }


def _informe(stats: dict) -> None:
    log.info("=== Resultado del motor de correlación ===")
    log.info("Eventos procesados:     %d", stats["eventos"])
    log.info("Duración:               %.2f s", stats["segundos"])
    log.info("Rendimiento:            %.0f EPS", stats["eps"])
    log.info("Rendimiento activo:     %.0f EPS (%.2f s de tráfico)",
             stats["eps_activo"], stats["segundos_activos"])
    log.info("Alertas generadas:      %d (%.2f %%)", stats["alertas"],
             100 * stats["alertas"] / max(stats["eventos"], 1))
    log.info("Sin coincidencia:       %d", stats["sin_coincidencia"])
    log.info("Eventos malformados:    %d", stats["malformados"])
    log.info("")
    log.info("Por nivel de correlación:")
    log.info("  L1 (IP destino):      %d", stats["L1"])
    log.info("  L2 (host/dominio):    %d  [exacto: %d | dominio: %d]",
             stats["L2"], stats["host_exacto"], stats["dominio_registrable"])
    log.info("  L3 (URL exacta):      %d", stats["L3"])
    log.info("")
    log.info("Por severidad: CRITICA=%d ALTA=%d MEDIA=%d BAJA=%d",
             stats["CRITICA"], stats["ALTA"], stats["MEDIA"], stats["BAJA"])
    log.info("")
    for nombre, clave in (("correlación", "latencia_correlacion_us"),
                          ("transporte", "latencia_transporte_us"),
                          ("extremo a extremo", "latencia_e2e_us")):
        p = stats.get(clave) or {}
        if not p:
            continue
        log.info("Latencia de %s (µs, n=%d):", nombre, p["n"])
        log.info("  min=%d  p50=%d  p90=%d  p95=%d  p99=%d  max=%d  media=%.1f",
                 p["min"], p["p50"], p["p90"], p["p95"], p["p99"],
                 p["max"], p["media"])


def main() -> None:
    p = argparse.ArgumentParser(description="Motor de enriquecimiento")
    p.add_argument("--from-beginning", action="store_true",
                   help="procesa el topic de eventos desde el principio")
    p.add_argument("--duracion", type=int, default=0,
                   help="segundos de ejecución; 0 para indefinido")
    p.add_argument("--inactividad", type=float, default=15.0,
                   help="finaliza tras N segundos sin eventos; 0 para desactivar")
    p.add_argument("--lote", type=int, default=500,
                   help="máximo de mensajes por llamada de consumo")
    p.add_argument("--grupo", default="motor-enriquecimiento",
                   help="identificador del grupo de consumo")
    p.add_argument("--salida", default=None,
                   help="fichero JSON donde volcar las estadísticas")
    p.add_argument("--calentamiento", type=float, default=5.0,
                   help="segundos iniciales cuyas muestras se descartan")
    args = p.parse_args()

    signal.signal(signal.SIGINT, _manejar_senal)
    signal.signal(signal.SIGTERM, _manejar_senal)

    log.info("Cargando estado de indicadores...")
    seguidor = SeguidorIocs(config.KAFKA_BOOTSTRAP, config.TOPIC_IOCS)
    estado = seguidor.cargar_inicial()
    log.info("Estado cargado: %d indicadores (%d mensajes, %d tombstones) en %.3f s",
             len(estado), estado.mensajes_leidos, estado.tombstones,
             estado.segundos_carga)
    log.info("Índices: %d hosts, %d dominios, %d URLs",
             len(estado.por_host), len(estado.por_dominio), len(estado.por_url))
    seguidor.iniciar_seguimiento()

    consumidor = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": args.grupo,
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 5000,
        "fetch.wait.max.ms": 50,       # baja espera: prioriza latencia
        "max.partition.fetch.bytes": 1048576,
    })
    consumidor.subscribe([config.TOPIC_EVENTOS])

    productor = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "client.id": "enrichment-engine",
        "linger.ms": 1,     # lote mínimo: la alerta debe salir cuanto antes
        "acks": 1,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 200000,
    })

    try:
        stats = ejecutar(consumidor, productor, seguidor, args)
    finally:
        seguidor.detener()
        consumidor.close()

    print()
    _informe(stats)

    if args.salida:
        destino = config.RAIZ / args.salida
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(json.dumps(stats, indent=2, ensure_ascii=False),
                           encoding="utf-8")
        log.info("Estadísticas guardadas en %s", args.salida)


if __name__ == "__main__":
    main()