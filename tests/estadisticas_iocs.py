#!/usr/bin/env python3
"""
Estadísticas del topic compactado `iocs`.

Este script cumple una doble función:

  1. Genera las tablas de caracterización del conjunto de indicadores que se
     incluyen en la memoria (proporción de IPs frente a dominios, tipos de
     amenaza, distribución de TLD, etc.).

  2. Demuestra de forma práctica el principio de diseño central del sistema:
     el estado completo de indicadores se reconstruye leyendo el topic
     compactado desde el desplazamiento inicial, sin base de datos externa.
     Es exactamente el mecanismo que empleará el motor de enriquecimiento.

Uso:
    python -m tests.estadisticas_iocs
    python -m tests.estadisticas_iocs --salida docs/resultados/perfil_iocs.md
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common import config  # noqa: E402


def rehidratar_estado(topic: str, timeout: float = 30.0) -> dict[str, dict]:
    """
    Reconstruye el estado de indicadores leyendo el topic desde el principio.

    Los mensajes con valor nulo (tombstones) eliminan la clave del estado,
    replicando la semántica de la compactación de log de Kafka.
    """
    consumidor = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": f"estadisticas-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    particion = TopicPartition(topic, 0, 0)
    consumidor.assign([particion])
    _, ultimo_offset = consumidor.get_watermark_offsets(particion, timeout=10)

    if ultimo_offset == 0:
        consumidor.close()
        raise SystemExit(f"El topic '{topic}' está vacío. Ejecuta antes el ingestor.")

    print(f"Rehidratando estado desde '{topic}' (offset final: {ultimo_offset})...")

    estado: dict[str, dict] = {}
    leidos = 0
    tombstones = 0
    inicio = time.monotonic()

    while time.monotonic() - inicio < timeout:
        mensaje = consumidor.poll(1.0)
        if mensaje is None:
            continue
        if mensaje.error():
            continue

        leidos += 1
        clave = mensaje.key().decode("utf-8") if mensaje.key() else None
        if clave is None:
            continue

        if mensaje.value() is None:
            estado.pop(clave, None)
            tombstones += 1
        else:
            estado[clave] = json.loads(mensaje.value())

        if mensaje.offset() >= ultimo_offset - 1:
            break

    duracion = time.monotonic() - inicio
    consumidor.close()

    print(f"  Mensajes leídos:      {leidos}")
    print(f"  Tombstones aplicados: {tombstones}")
    print(f"  Hosts en el estado:   {len(estado)}")
    print(f"  Tiempo de arranque:   {duracion:.2f} s")
    print()
    return estado


def analizar(estado: dict[str, dict]) -> list[str]:
    """Genera las tablas del perfil en formato Markdown."""
    total = len(estado)
    ips = sum(1 for i in estado.values() if i.get("es_ip"))
    dominios = total - ips

    urls_totales = sum(i.get("total_urls", 0) for i in estado.values())
    urls_activas = sum(i.get("urls_activas", 0) for i in estado.values())
    sin_activas = sum(1 for i in estado.values() if i.get("urls_activas", 0) == 0)

    amenazas = Counter()
    etiquetas = Counter()
    tlds = Counter()
    for ind in estado.values():
        amenazas.update(ind.get("amenazas", []))
        etiquetas.update(ind.get("etiquetas", []))
        dominio = ind.get("dominio_registrado")
        if dominio and "." in dominio:
            tlds[dominio.rsplit(".", 1)[-1]] += 1

    top_urls = sorted(
        estado.values(), key=lambda i: i.get("total_urls", 0), reverse=True
    )[:10]

    L: list[str] = []
    L.append("# Perfil del conjunto de indicadores de compromiso\n")
    L.append(f"_Generado el {time.strftime('%Y-%m-%d %H:%M:%S')}_\n")

    L.append("\n## Resumen general\n")
    L.append("| Métrica | Valor |")
    L.append("|---|---|")
    L.append(f"| Hosts únicos en el estado | {total} |")
    L.append(f"| URLs maliciosas representadas | {urls_totales} |")
    L.append(f"| Factor de agregación (URLs por host) | {urls_totales / total:.2f} |")
    L.append(f"| URLs marcadas como activas | {urls_activas} "
             f"({100 * urls_activas / max(urls_totales, 1):.1f} %) |")
    L.append(f"| Hosts sin ninguna URL activa | {sin_activas} "
             f"({100 * sin_activas / max(total, 1):.1f} %) |")

    L.append("\n## Naturaleza del host: IP literal frente a nombre de dominio\n")
    L.append("| Tipo de indicador | Cantidad | Porcentaje |")
    L.append("|---|---|---|")
    L.append(f"| Dirección IP literal | {ips} | {100 * ips / max(total, 1):.1f} % |")
    L.append(f"| Nombre de dominio | {dominios} | {100 * dominios / max(total, 1):.1f} % |")
    L.append(f"| **Total** | **{total}** | **100 %** |")

    L.append("\n## Tipos de amenaza declarados\n")
    L.append("| Tipo de amenaza | Hosts |")
    L.append("|---|---|")
    for nombre, cuenta in amenazas.most_common(10):
        L.append(f"| `{nombre}` | {cuenta} |")

    if tlds:
        L.append("\n## Dominios de primer nivel más frecuentes\n")
        L.append("| TLD | Hosts |")
        L.append("|---|---|")
        for nombre, cuenta in tlds.most_common(15):
            L.append(f"| `.{nombre}` | {cuenta} |")

    L.append("\n## Familias de malware más etiquetadas\n")
    L.append("| Etiqueta | Hosts |")
    L.append("|---|---|")
    for nombre, cuenta in etiquetas.most_common(20):
        L.append(f"| `{nombre}` | {cuenta} |")

    L.append("\n## Hosts con mayor concentración de URLs\n")
    L.append("| Host | Tipo | URLs totales | URLs activas |")
    L.append("|---|---|---|---|")
    for ind in top_urls:
        tipo = "IP" if ind.get("es_ip") else "Dominio"
        L.append(f"| `{ind['host']}` | {tipo} | {ind.get('total_urls', 0)} "
                 f"| {ind.get('urls_activas', 0)} |")

    return L


def main() -> None:
    parser = argparse.ArgumentParser(description="Perfil del topic de IOCs")
    parser.add_argument("--topic", default=config.TOPIC_IOCS)
    parser.add_argument("--salida", default="docs/resultados/perfil_iocs.md")
    args = parser.parse_args()

    estado = rehidratar_estado(args.topic)
    lineas = analizar(estado)

    texto = "\n".join(lineas) + "\n"
    print(texto)

    destino = config.RAIZ / args.salida
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(texto, encoding="utf-8")
    print(f"\n[OK] Perfil guardado en {args.salida}")


if __name__ == "__main__":
    main()