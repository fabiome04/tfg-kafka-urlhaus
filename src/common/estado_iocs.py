"""
Estado de indicadores: carga inicial y seguimiento continuo.

Este módulo materializa el principio de diseño central del sistema: el topic
`iocs`, al estar compactado, contiene exactamente una entrada por host y puede
leerse íntegramente para reconstruir el conjunto de indicadores en memoria.

Ofrece dos modos de uso:

  - `cargar_estado_iocs()`: carga puntual, empleada por el script de
    caracterización y por el simulador de eventos.

  - `SeguidorIocs`: carga inicial seguida de seguimiento continuo en un hilo
    de segundo plano, empleada por el motor de enriquecimiento. Permite que
    las actualizaciones publicadas por el ingestor se incorporen al estado sin
    detener el procesamiento de eventos.
"""
from __future__ import annotations

import json
import threading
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
    offset_final: int = 0  # primer offset no consumido; punto de reanudación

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

    def aplicar(self, clave: str, valor: dict | None) -> None:
        """Aplica una actualización individual manteniendo los índices."""
        if valor is None:
            anterior = self.por_host.pop(clave, None)
            if anterior:
                dominio = anterior.get("dominio_registrado")
                if dominio and self.por_dominio.get(dominio) is anterior:
                    self.por_dominio.pop(dominio, None)
                for url in anterior.get("urls", []):
                    if self.por_url.get(url) is anterior:
                        self.por_url.pop(url, None)
            self.tombstones += 1
            return

        self.por_host[clave] = valor
        dominio = valor.get("dominio_registrado")
        if dominio:
            self.por_dominio[dominio] = valor
        for url in valor.get("urls", []):
            self.por_url[url] = valor

    @property
    def hosts_ip(self) -> list[dict]:
        return [i for i in self.por_host.values() if i.get("es_ip")]

    @property
    def hosts_dominio(self) -> list[dict]:
        return [i for i in self.por_host.values() if not i.get("es_ip")]


def _crear_consumidor(bootstrap: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"estado-iocs-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })


def cargar_estado_iocs(bootstrap: str, topic: str,
                       timeout: float = 60.0) -> EstadoIocs:
    """
    Lee el topic completo desde el desplazamiento inicial y reconstruye el
    estado. Los mensajes con valor nulo (tombstones) retiran la clave.
    """
    consumidor = _crear_consumidor(bootstrap)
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
        if mensaje is None or mensaje.error():
            continue

        estado.mensajes_leidos += 1
        estado.offset_final = mensaje.offset() + 1

        clave = mensaje.key().decode("utf-8") if mensaje.key() else None
        if clave is not None:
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


class SeguidorIocs:
    """
    Mantiene el estado de indicadores actualizado en segundo plano.

    Tras la carga inicial —bloqueante, de modo que el motor no comience a
    procesar eventos con un estado incompleto—, un hilo demonio continúa
    consumiendo el topic e incorporando las actualizaciones que publique el
    ingestor.

    El acceso concurrente no requiere bloqueo explícito en la ruta de lectura:
    las operaciones sobre diccionarios de Python son atómicas respecto al
    intérprete, y una consulta que se solape con una actualización devolverá el
    valor anterior o el nuevo, nunca un estado intermedio. Evitar el bloqueo en
    la ruta crítica resulta relevante dado que se ejecuta una vez por evento.
    """

    def __init__(self, bootstrap: str, topic: str):
        self.bootstrap = bootstrap
        self.topic = topic
        self.estado = EstadoIocs()
        self._consumidor: Consumer | None = None
        self._hilo: threading.Thread | None = None
        self._parar = threading.Event()
        self.actualizaciones = 0

    def cargar_inicial(self, timeout: float = 60.0) -> EstadoIocs:
        """Carga bloqueante del estado completo."""
        self.estado = cargar_estado_iocs(self.bootstrap, self.topic, timeout)
        return self.estado

    def iniciar_seguimiento(self) -> None:
        """Arranca el hilo que incorpora actualizaciones posteriores."""
        self._consumidor = _crear_consumidor(self.bootstrap)
        # Se reanuda en el offset exacto donde terminó la carga inicial, no en
        # el watermark actual: los mensajes publicados durante la carga se
        # perderían hasta el siguiente ciclo del ingestor.
        particion = TopicPartition(self.topic, 0, self.estado.offset_final)
        self._consumidor.assign([particion])

        self._hilo = threading.Thread(target=self._bucle, daemon=True,
                                      name="seguidor-iocs")
        self._hilo.start()

    def _bucle(self) -> None:
        while not self._parar.is_set():
            mensaje = self._consumidor.poll(0.5)
            if mensaje is None or mensaje.error():
                continue
            clave = mensaje.key().decode("utf-8") if mensaje.key() else None
            if clave is None:
                continue
            valor = json.loads(mensaje.value()) if mensaje.value() else None
            self.estado.aplicar(clave, valor)
            self.actualizaciones += 1

    def detener(self) -> None:
        self._parar.set()
        if self._hilo:
            self._hilo.join(timeout=3)
        if self._consumidor:
            self._consumidor.close()