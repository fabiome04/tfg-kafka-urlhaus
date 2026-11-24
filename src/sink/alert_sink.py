#!/usr/bin/env python3
"""
Sumidero de alertas: consumo, presentación y persistencia.

Último componente de la tubería. Consume el topic `alertas`, presenta las de
mayor severidad por consola y las persiste en una base de datos SQLite que
permite consultas posteriores.

La elección de SQLite frente a un motor de búsqueda como Elasticsearch
responde al alcance del prototipo: proporciona persistencia consultable
mediante SQL sin introducir un servicio adicional que desplegar y mantener.
La integración con una plataforma de análisis se recoge como línea de trabajo
futuro.

Uso:
    python -m src.sink.alert_sink
    python -m src.sink.alert_sink --umbral 80 --desde-inicio
    python -m src.sink.alert_sink --informe
    python -m src.sink.alert_sink --informe --run 0821211016
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common import config  # noqa: E402

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s",
                    datefmt="%H:%M:%S")
log = logging.getLogger("sumidero")

BD = config.DIR_DATOS / "alertas.db"

ESQUEMA = """
CREATE TABLE IF NOT EXISTS alertas (
    alert_id                TEXT PRIMARY KEY,
    event_id                TEXT,
    run_id                  TEXT,
    fecha                   TEXT,
    ts_event                INTEGER,
    ts_alerta               INTEGER,
    latencia_correlacion_us INTEGER,
    latencia_transporte_us  INTEGER,
    latencia_e2e_us         INTEGER,
    nivel                   TEXT,
    criterio                TEXT,
    severidad               INTEGER,
    clasificacion           TEXT,
    source                  TEXT,
    src_ip                  TEXT,
    dst_ip                  TEXT,
    dst_port                INTEGER,
    host                    TEXT,
    url                     TEXT,
    accion                  TEXT,
    bytes_in                INTEGER,
    ioc_host                TEXT,
    ioc_es_ip               INTEGER,
    ioc_amenazas            TEXT,
    ioc_primera_vez         TEXT,
    ioc_reporters           TEXT,
    ioc_urls_activas        INTEGER,
    ioc_etiquetas           TEXT,
    ioc_referencia          TEXT,
    gt_malicioso            INTEGER,
    gt_nivel_esperado       TEXT
);
CREATE INDEX IF NOT EXISTS idx_sev   ON alertas(severidad DESC);
CREATE INDEX IF NOT EXISTS idx_nivel ON alertas(nivel);
CREATE INDEX IF NOT EXISTS idx_src   ON alertas(src_ip);
CREATE INDEX IF NOT EXISTS idx_ioc   ON alertas(ioc_host);
CREATE INDEX IF NOT EXISTS idx_run   ON alertas(run_id);
"""

CAMPOS = [
    "alert_id", "event_id", "run_id", "fecha", "ts_event", "ts_alerta",
    "latencia_correlacion_us", "latencia_transporte_us", "latencia_e2e_us",
    "nivel", "criterio", "severidad", "clasificacion", "source",
    "src_ip", "dst_ip", "dst_port", "host", "url", "accion", "bytes_in",
    "ioc_host", "ioc_es_ip", "ioc_amenazas", "ioc_primera_vez",
    "ioc_reporters","ioc_urls_activas", "ioc_etiquetas",
    "ioc_referencia", "gt_malicioso", "gt_nivel_esperado",
]

_parar = False


def _senal(signum, frame):
    global _parar
    _parar = True
    log.info("Señal recibida, finalizando...")


def abrir_bd() -> sqlite3.Connection:
    conexion = sqlite3.connect(BD)
    conexion.executescript(ESQUEMA)
    # Registro de escritura anticipada: mejora sensiblemente el rendimiento
    # de inserción sostenida frente al modo por defecto.
    conexion.execute("PRAGMA journal_mode=WAL")
    conexion.execute("PRAGMA synchronous=NORMAL")
    conexion.commit()
    return conexion


def aplanar(alerta: dict) -> tuple:
    """Convierte la alerta anidada en una fila de la tabla."""
    ioc = alerta.get("ioc") or {}
    gt = alerta.get("ground_truth") or {}
    ts = alerta.get("ts_alerta", 0)
    fecha = datetime.fromtimestamp(ts / 1e9, tz=timezone.utc).isoformat() if ts else ""
    return (
        alerta.get("alert_id"), alerta.get("event_id"), alerta.get("run_id"),
        fecha, alerta.get("ts_event"), ts,
        alerta.get("latencia_correlacion_us"),
        alerta.get("latencia_transporte_us"),
        alerta.get("latencia_e2e_us"),
        alerta.get("nivel"), alerta.get("criterio"),
        alerta.get("severidad"), alerta.get("clasificacion"),
        alerta.get("source"), alerta.get("src_ip"), alerta.get("dst_ip"),
        alerta.get("dst_port"), alerta.get("host"), alerta.get("url"),
        alerta.get("action"), alerta.get("bytes_in"),
        ioc.get("host"), 1 if ioc.get("es_ip") else 0,
        ",".join(ioc.get("amenazas", [])), ioc.get("primera_vez"),
        ",".join(ioc.get("reporters", [])),
        ioc.get("urls_activas"), ",".join(ioc.get("etiquetas", [])),
        ioc.get("referencia"),
        1 if gt.get("malicioso") else 0, gt.get("nivel_esperado"),
    )


def mostrar(alerta: dict) -> None:
    """Presentación compacta de una alerta por consola."""
    destino = alerta.get("url") or alerta.get("host") or alerta.get("dst_ip")
    ioc = alerta.get("ioc") or {}
    etiquetas = ", ".join(ioc.get("etiquetas", [])[:3]) or "sin etiquetas"
    print(f"[{alerta['clasificacion']:<8}] {alerta['severidad']:3d}  "
          f"{alerta['nivel']}/{alerta['criterio']:<20} "
          f"{alerta['src_ip']:<15} -> {str(destino)[:58]}")
    print(f"           IOC: {ioc.get('host')}  "
          f"({ioc.get('urls_activas', 0)} activas)  [{etiquetas}]")


# --------------------------------------------------------------------------
# Consumo
# --------------------------------------------------------------------------

def consumir(args) -> None:
    conexion = abrir_bd()
    consumidor = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": args.grupo,
        "auto.offset.reset": "earliest" if args.desde_inicio else "latest",
        "enable.auto.commit": True,
    })
    consumidor.subscribe([config.TOPIC_ALERTAS])

    total = 0
    mostradas = 0
    lote: list[tuple] = []
    ultimo_volcado = time.perf_counter()
    ultimo_mensaje = time.perf_counter()

    log.info("Persistiendo en %s (Ctrl+C para detener)", BD)
    log.info("Mostrando alertas con severidad >= %d", args.umbral)

    while not _parar:
        ahora = time.perf_counter()
        if args.inactividad and total and (ahora - ultimo_mensaje) > args.inactividad:
            log.info("Sin alertas durante %.0f s: se finaliza.", args.inactividad)
            break

        mensajes = consumidor.consume(num_messages=200, timeout=0.5)
        if mensajes:
            ultimo_mensaje = time.perf_counter()

        for mensaje in mensajes:
            if mensaje.error():
                continue
            try:
                alerta = json.loads(mensaje.value())
            except (json.JSONDecodeError, TypeError):
                continue

            total += 1
            lote.append(aplanar(alerta))

            if alerta.get("severidad", 0) >= args.umbral:
                mostrar(alerta)
                mostradas += 1

        # Volcado por lotes: una transacción por alerta penalizaría
        # gravemente el rendimiento en ráfagas.
        if lote and (len(lote) >= 200 or time.perf_counter() - ultimo_volcado > 2):
            conexion.executemany(
                f"INSERT OR REPLACE INTO alertas ({','.join(CAMPOS)}) "
                f"VALUES ({','.join('?' * len(CAMPOS))})", lote)
            conexion.commit()
            lote.clear()
            ultimo_volcado = time.perf_counter()

    if lote:
        conexion.executemany(
            f"INSERT OR REPLACE INTO alertas ({','.join(CAMPOS)}) "
            f"VALUES ({','.join('?' * len(CAMPOS))})", lote)
        conexion.commit()

    consumidor.close()
    log.info("Alertas persistidas: %d (mostradas por consola: %d)", total, mostradas)
    log.info("Total acumulado en la base de datos: %d",
             conexion.execute("SELECT COUNT(*) FROM alertas").fetchone()[0])
    conexion.close()


# --------------------------------------------------------------------------
# Informe
# --------------------------------------------------------------------------

def informe(run: str | None) -> None:
    if not BD.exists():
        raise SystemExit(f"No existe la base de datos {BD}. Ejecuta antes el sumidero.")

    conexion = sqlite3.connect(BD)
    filtro = "WHERE run_id = ?" if run else ""
    parametros = (run,) if run else ()

    def consulta(sql: str, extra: tuple = ()):
        return conexion.execute(sql, parametros + extra).fetchall()

    total = consulta(f"SELECT COUNT(*) FROM alertas {filtro}")[0][0]
    if total == 0:
        raise SystemExit("No hay alertas que cumplan el criterio.")

    print(f"\n# Informe de alertas{f' — ejecución {run}' if run else ''}\n")
    print(f"Alertas registradas: {total}\n")

    print("## Distribución por nivel de correlación\n")
    print("| Nivel | Criterio | Alertas | Porcentaje |")
    print("|---|---|---|---|")
    for nivel, criterio, n in consulta(
            f"SELECT nivel, criterio, COUNT(*) FROM alertas {filtro} "
            "GROUP BY nivel, criterio ORDER BY nivel DESC"):
        print(f"| {nivel} | `{criterio}` | {n} | {100*n/total:.1f} % |")

    print("\n## Distribución por severidad\n")
    print("| Clasificación | Alertas | Porcentaje | Severidad media |")
    print("|---|---|---|---|")
    orden = {"CRITICA": 0, "ALTA": 1, "MEDIA": 2, "BAJA": 3}
    filas = consulta(f"SELECT clasificacion, COUNT(*), AVG(severidad) "
                     f"FROM alertas {filtro} GROUP BY clasificacion")
    for clase, n, media in sorted(filas, key=lambda f: orden.get(f[0], 9)):
        print(f"| {clase} | {n} | {100*n/total:.1f} % | {media:.1f} |")

    print("\n## Equipos internos con más alertas\n")
    print("| Equipo | Alertas | Severidad máxima |")
    print("|---|---|---|")
    for ip, n, maxima in consulta(
            f"SELECT src_ip, COUNT(*), MAX(severidad) FROM alertas {filtro} "
            "GROUP BY src_ip ORDER BY COUNT(*) DESC LIMIT 10"):
        print(f"| `{ip}` | {n} | {maxima} |")

    print("\n## Indicadores más contactados\n")
    print("| Indicador | Tipo | Alertas | URLs activas |")
    print("|---|---|---|---|")
    for host, es_ip, n, activas in consulta(
            f"SELECT ioc_host, ioc_es_ip, COUNT(*), MAX(ioc_urls_activas) "
            f"FROM alertas {filtro} GROUP BY ioc_host "
            "ORDER BY COUNT(*) DESC LIMIT 10"):
        print(f"| `{host}` | {'IP' if es_ip else 'Dominio'} | {n} | {activas} |")

    print("\n## Latencias registradas (µs)\n")
    print("| Métrica | Mínimo | Media | Máximo |")
    print("|---|---|---|---|")
    for etiqueta, columna in (("Correlación", "latencia_correlacion_us"),
                              ("Transporte", "latencia_transporte_us"),
                              ("Extremo a extremo", "latencia_e2e_us")):
        fila = consulta(f"SELECT MIN({columna}), AVG({columna}), MAX({columna}) "
                        f"FROM alertas {filtro}")[0]
        if fila[0] is None:
            continue
        print(f"| {etiqueta} | {fila[0]} | {fila[1]:.1f} | {fila[2]} |")

    # El ground truth solo está disponible en el entorno de pruebas.
    fp = consulta(f"SELECT COUNT(*) FROM alertas {filtro} "
                  f"{'AND' if filtro else 'WHERE'} gt_malicioso = 0")[0][0]
    print(f"\n## Contraste con el ground truth\n")
    print(f"- Alertas sobre eventos declarados maliciosos: {total - fp}")
    print(f"- Alertas sobre eventos declarados legítimos (falsos positivos): {fp}")
    print(f"- Precisión: {100 * (total - fp) / total:.2f} %")

    conexion.close()


def main() -> None:
    p = argparse.ArgumentParser(description="Sumidero de alertas")
    p.add_argument("--umbral", type=int, default=60,
                   help="severidad mínima para mostrar por consola")
    p.add_argument("--desde-inicio", action="store_true",
                   help="consume el topic desde el principio")
    p.add_argument("--inactividad", type=float, default=20.0,
                   help="finaliza tras N segundos sin alertas; 0 para desactivar")
    p.add_argument("--grupo", default="sumidero-alertas")
    p.add_argument("--informe", action="store_true",
                   help="no consume: genera un informe desde la base de datos")
    p.add_argument("--run", default=None,
                   help="limita el informe a una ejecución concreta")
    args = p.parse_args()

    signal.signal(signal.SIGINT, _senal)
    signal.signal(signal.SIGTERM, _senal)

    if args.informe:
        informe(args.run)
    else:
        consumir(args)


if __name__ == "__main__":
    main()