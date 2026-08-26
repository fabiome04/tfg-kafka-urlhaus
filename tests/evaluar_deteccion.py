#!/usr/bin/env python3
"""
Evaluación automática de la calidad de la detección.

Reúne los eventos publicados con las alertas generadas a través del campo
`event_id` y calcula la matriz de confusión y las métricas derivadas, tanto
globales como desglosadas por nivel de correlación.

Sustituye la comparación manual entre las estadísticas del simulador y las del
motor, que resulta laboriosa y no permite detectar coincidencias cruzadas
—un evento generado para el nivel L2 que fuese detectado por el L1, por
ejemplo, contaría como acierto en el recuento agregado pese a constituir un
comportamiento distinto del previsto—.

El filtrado por identificador de ejecución es necesario porque los topics
acumulan sucesivas pruebas. Sin él, se mezclarían eventos de ejecuciones
distintas.

Uso:
    python -m tests.evaluar_deteccion
    python -m tests.evaluar_deteccion --run 0821211016
    python -m tests.evaluar_deteccion --salida docs/resultados/deteccion.md
"""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from collections import Counter, defaultdict
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common import config  # noqa: E402

NIVELES = ["L1", "L2", "L3"]


def leer_topic(topic: str, timeout: float = 120.0) -> list[dict]:
    """Lee íntegramente un topic, recorriendo todas sus particiones."""
    consumidor = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": f"evaluador-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    metadatos = consumidor.list_topics(topic, timeout=10)
    particiones = list(metadatos.topics[topic].partitions.keys())

    asignacion, finales = [], {}
    for pid in particiones:
        tp = TopicPartition(topic, pid, 0)
        _, ultimo = consumidor.get_watermark_offsets(
            TopicPartition(topic, pid), timeout=10)
        finales[pid] = ultimo
        if ultimo > 0:
            asignacion.append(tp)

    if not asignacion:
        consumidor.close()
        return []

    consumidor.assign(asignacion)
    pendientes = {p: finales[p] for p in finales if finales[p] > 0}
    registros: list[dict] = []

    import time
    inicio = time.perf_counter()
    while pendientes and time.perf_counter() - inicio < timeout:
        mensajes = consumidor.consume(num_messages=1000, timeout=1.0)
        if not mensajes:
            continue
        for mensaje in mensajes:
            if mensaje.error():
                continue
            try:
                registros.append(json.loads(mensaje.value()))
            except (json.JSONDecodeError, TypeError):
                continue
            pid = mensaje.partition()
            if pid in pendientes and mensaje.offset() >= pendientes[pid] - 1:
                pendientes.pop(pid)

    consumidor.close()
    return registros


def evaluar(eventos: list[dict], alertas: list[dict]) -> dict:
    alertas_por_evento = {a["event_id"]: a for a in alertas}

    vp = fp = fn = vn = 0
    esperado_vs_obtenido: dict[str, Counter] = defaultdict(Counter)
    no_detectados: dict[str, int] = Counter()
    falsos_positivos: list[dict] = []
    por_nivel_generados: Counter = Counter()

    for evento in eventos:
        gt = evento.get("ground_truth") or {}
        es_malicioso = bool(gt.get("malicioso"))
        nivel_esperado = gt.get("nivel_esperado")
        alerta = alertas_por_evento.get(evento["event_id"])

        if es_malicioso:
            por_nivel_generados[nivel_esperado] += 1
            if alerta:
                vp += 1
                esperado_vs_obtenido[nivel_esperado][alerta["nivel"]] += 1
            else:
                fn += 1
                no_detectados[nivel_esperado] += 1
        else:
            if alerta:
                fp += 1
                if len(falsos_positivos) < 10:
                    falsos_positivos.append({
                        "host": alerta.get("host") or alerta.get("dst_ip"),
                        "nivel": alerta.get("nivel"),
                        "criterio": alerta.get("criterio"),
                        "ioc_host": (alerta.get("ioc") or {}).get("host"),
                    })
            else:
                vn += 1

    precision = vp / (vp + fp) if (vp + fp) else 0.0
    exhaustividad = vp / (vp + fn) if (vp + fn) else 0.0
    f1 = (2 * precision * exhaustividad / (precision + exhaustividad)
          if (precision + exhaustividad) else 0.0)
    especificidad = vn / (vn + fp) if (vn + fp) else 0.0

    return {
        "eventos": len(eventos), "alertas": len(alertas),
        "vp": vp, "fp": fp, "fn": fn, "vn": vn,
        "precision": precision, "exhaustividad": exhaustividad,
        "f1": f1, "especificidad": especificidad,
        "generados": dict(por_nivel_generados),
        "matriz_niveles": {k: dict(v) for k, v in esperado_vs_obtenido.items()},
        "no_detectados": dict(no_detectados),
        "falsos_positivos": falsos_positivos,
    }


def formatear(r: dict, run: str | None) -> str:
    L: list[str] = []
    L.append(f"# Evaluación de la detección"
             f"{f' — ejecución {run}' if run else ''}\n")
    L.append(f"Eventos analizados: {r['eventos']} | Alertas emitidas: {r['alertas']}\n")

    L.append("\n## Matriz de confusión\n")
    L.append("| | Alerta emitida | Sin alerta |")
    L.append("|---|---|---|")
    L.append(f"| **Evento malicioso** | {r['vp']} (VP) | {r['fn']} (FN) |")
    L.append(f"| **Evento legítimo** | {r['fp']} (FP) | {r['vn']} (VN) |")

    L.append("\n## Métricas de calidad\n")
    L.append("| Métrica | Valor | Definición |")
    L.append("|---|---|---|")
    L.append(f"| Precisión | {r['precision']*100:.2f} % | Alertas correctas sobre alertas emitidas |")
    L.append(f"| Exhaustividad | {r['exhaustividad']*100:.2f} % | Amenazas detectadas sobre amenazas presentes |")
    L.append(f"| Valor F | {r['f1']:.4f} | Media armónica de ambas |")
    L.append(f"| Especificidad | {r['especificidad']*100:.2f} % | Eventos legítimos correctamente descartados |")

    L.append("\n## Correspondencia entre nivel esperado y nivel de detección\n")
    L.append("| Nivel esperado | Generados | " +
             " | ".join(f"Detectado {n}" for n in NIVELES) + " | No detectados |")
    L.append("|---|---|" + "---|" * (len(NIVELES) + 1))
    for nivel in NIVELES:
        generados = r["generados"].get(nivel, 0)
        obtenidos = r["matriz_niveles"].get(nivel, {})
        celdas = " | ".join(str(obtenidos.get(n, 0)) for n in NIVELES)
        L.append(f"| {nivel} | {generados} | {celdas} | "
                 f"{r['no_detectados'].get(nivel, 0)} |")

    diagonal = all(
        r["matriz_niveles"].get(n, {}).get(n, 0) == r["generados"].get(n, 0)
        for n in NIVELES)
    L.append("")
    if diagonal and r["fp"] == 0 and r["fn"] == 0:
        L.append("La matriz es estrictamente diagonal: todo evento malicioso fue detectado "
                 "por el nivel de correlación previsto, sin coincidencias cruzadas, y ningún "
                 "evento legítimo generó alerta.")
    else:
        L.append("La matriz presenta coincidencias fuera de la diagonal, lo que indica que "
                 "algunos eventos fueron detectados por un nivel distinto al previsto.")

    if r["falsos_positivos"]:
        L.append("\n## Muestra de falsos positivos\n")
        L.append("| Destino del evento | Nivel | Criterio | Indicador coincidente |")
        L.append("|---|---|---|---|")
        for fp in r["falsos_positivos"]:
            L.append(f"| `{fp['host']}` | {fp['nivel']} | `{fp['criterio']}` "
                     f"| `{fp['ioc_host']}` |")

    return "\n".join(L) + "\n"


def main() -> None:
    p = argparse.ArgumentParser(description="Evaluación de la detección")
    p.add_argument("--run", default=None,
                   help="identificador de ejecución; por defecto, el más reciente")
    p.add_argument("--salida", default=None, help="fichero Markdown de salida")
    args = p.parse_args()

    print("Leyendo el topic de eventos...")
    eventos = leer_topic(config.TOPIC_EVENTOS)
    print(f"  {len(eventos)} eventos")

    print("Leyendo el topic de alertas...")
    alertas = leer_topic(config.TOPIC_ALERTAS)
    print(f"  {len(alertas)} alertas")

    run = args.run
    if run is None:
        ejecuciones = [e.get("run_id") for e in eventos if e.get("run_id")]
        if ejecuciones:
            run = max(ejecuciones)
            print(f"Ejecución más reciente detectada: {run}")

    if run:
        eventos = [e for e in eventos if e.get("run_id") == run]
        alertas = [a for a in alertas if a.get("run_id") == run]
        print(f"Tras filtrar: {len(eventos)} eventos, {len(alertas)} alertas")

    if not eventos:
        raise SystemExit("No hay eventos que evaluar. ¿Falta el campo run_id?")

    texto = formatear(evaluar(eventos, alertas), run)
    print("\n" + texto)

    if args.salida:
        destino = config.RAIZ / args.salida
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(texto, encoding="utf-8")
        print(f"[OK] Guardado en {args.salida}")


if __name__ == "__main__":
    main()