"""
Carga del estado de indicadores desde el topic compactado.

Este módulo materializa el principio de diseño central del sistema: el topic
`iocs`, al estar compactado, contiene exactamente una entrada por host y puede
leerse íntegramente para reconstruir el conjunto de indicadores en memoria.

Lo utilizan tres componentes:
  - el script de estadísticas, para caracterizar el conjunto;
  - el simulador de eventos, para extraer muestras con las que generar
    tráfico malicioso verificable;
  - el motor de enriquecimiento, como estado de correlación.
"""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field

from confluent_kafka import Consumer, TopicPartition


@dataclass
class EstadoIocs:
    """Conjunto de indicadores indexado para consulta en tiempo constante."""

    por_host: dict[str, dict] = field(default_factory=dict)
    por_dominio: dict[str, dict] = field(default_factory=dict)
    por_url: dict[str, dict] = field(default_factory=dict)

    mensajes_leidos: int = 0
    tombstones: int = 0
    segundos_carga: float = 0.0

    def __len__(self) -> int:
        return len(self.por_host)

    def reindexar(self) -> None:
        """
        Construye los índices secundarios a partir del índice principal.

        El índice por dominio registrable permite detectar subdominios no
        catalogados de forma individual; el índice por URL soporta la
        correlación de nivel 3.
        """
        self.por_dominio.clear()
        self.por_url.clear()
        for indicador in self.por_host.values():
            dominio = indicador.get("dominio_registrado")
            if dominio:
                self.por_dominio.setdefault(dominio, indicador)
            for url in indicador.get("urls", []):
                self.por_url[url] = indicador

    # -- Consultas -------------------------------------------------------

    @property
    def hosts_ip(self) -> list[dict]:
        return [i for i in self.por_host.values() if i.get("es_ip")]

    @property
    def hosts_dominio(self) -> list[dict]:
        return [i for i in self.por_host.values() if not i.get("es_ip")]


def cargar_estado_iocs(bootstrap: str, topic: str,
                       timeout: float = 60.0) -> EstadoIocs:
    """
    Lee el topic completo desde el desplazamiento inicial y reconstruye el
    estado. Los mensajes con valor nulo (tombstones) retiran la clave.
    """
    consumidor = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"carga-iocs-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        
    })

    particion = TopicPartition(topic, 0, 0)
    consumidor.assign([particion])
    _, ultimo_offset = consumidor.get_watermark_offsets(particion, timeout=10)

    estado = EstadoIocs()

    if ultimo_offset == 0:
        consumidor.close()
        raise SystemExit(
            f"El topic '{topic}' está vacío. Ejecuta antes el ingestor:\n"
            "    python -m src.ingestor.ioc_ingestor --once"
        )

    inicio = time.perf_counter()
    while time.perf_counter() - inicio < timeout:
        mensaje = consumidor.poll(1.0)
        if mensaje is None:
            continue
        if mensaje.error():
            continue

        estado.mensajes_leidos += 1
        clave = mensaje.key().decode("utf-8") if mensaje.key() else None
        if clave is None:
            continue

        if mensaje.value() is None:
            estado.por_host.pop(clave, None)
            estado.tombstones += 1
        else:
            estado.por_host[clave] = json.loads(mensaje.value())

        if mensaje.offset() >= ultimo_offset - 1:
            break

    estado.segundos_carga = time.perf_counter() - inicio
    consumidor.close()
    estado.reindexar()
    return estado