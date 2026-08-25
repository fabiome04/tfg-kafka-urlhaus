#!/usr/bin/env python3
"""
Simulador de eventos de red hacia el topic `eventos`.

Genera telemetría sintética correspondiente a dos tipos de dispositivo:

  - Cortafuegos: opera en capa de red. Conoce IP y puerto de destino,
    pero no el nombre de host ni la URL. Solo puede ejercitar el nivel L1.

  - IDS / proxy con inspección HTTP: conoce además el nombre de host y la
    ruta solicitada. Ejercita los niveles L2 y L3.

MUESTREO ESTRATIFICADO
----------------------
El conjunto de indicadores está dominado por direcciones IP (en torno al 92 %),
consecuencia del predominio de campañas de botnets de IoT en la fuente. Un
muestreo aleatorio produciría tráfico malicioso compuesto casi exclusivamente
por IPs, dejando sin ejercitar los niveles de correlación basados en nombres.

El simulador extrae por tanto muestras de forma estratificada, con cuotas
explícitas por nivel de correlación. Se trata de un sesgo introducido
deliberadamente para cubrir el espacio de pruebas, no de una representación
fiel de la distribución de la fuente, y como tal se declara en la memoria.

GROUND TRUTH
------------
Cada evento incorpora un bloque `ground_truth` que declara si fue generado
como malicioso y qué nivel de correlación debería detectarlo. Sin esta
información no es posible calcular precisión, exhaustividad ni falsos
positivos: únicamente contar alertas, que no es una métrica de calidad.

Se garantiza además que el tráfico benigno NO coincide con ningún indicador,
comprobando cada destino generado contra el estado de IOCs.

Uso:
    python -m src.simulator.event_simulator --eps 500 --duration 60
    python -m src.simulator.event_simulator --eps 2000 --duration 30 --seed 42
    python -m src.simulator.event_simulator --eps 100 --duration 10 --dry-run
"""
from __future__ import annotations

import argparse
import ipaddress
import json
import logging
import random
import signal
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common import config  # noqa: E402
from src.common.estado_iocs import EstadoIocs, cargar_estado_iocs  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("simulador")

# Destinos legítimos para el tráfico benigno. Se emplea un conjunto fijo y
# reconocible en lugar de cadenas aleatorias, de modo que la inspección
# manual de los eventos resulte interpretable.
DOMINIOS_BENIGNOS = [
    "google.com", "www.google.com", "github.com", "raw.githubusercontent.com",
    "wikipedia.org", "es.wikipedia.org", "microsoft.com", "update.microsoft.com",
    "ubuntu.com", "archive.ubuntu.com", "debian.org", "python.org",
    "pypi.org", "files.pythonhosted.org", "cloudflare.com", "amazon.com",
    "aws.amazon.com", "office.com", "outlook.com", "slack.com",
    "atlassian.net", "stackoverflow.com", "docker.com", "hub.docker.com",
    "npmjs.com", "mozilla.org", "apple.com", "adobe.com",
    "linkedin.com", "zoom.us", "dropbox.com", "salesforce.com",
    "uvigo.gal", "usc.gal", "udc.gal", "boe.es",
]

RUTAS_BENIGNAS = [
    "/", "/index.html", "/api/v1/status", "/static/app.js", "/favicon.ico",
    "/search?q=kafka", "/downloads/update.bin", "/assets/style.css",
]

PUERTOS_WEB = [80, 443, 443, 443, 8080, 8443]

_parar = False


def _manejar_senal(signum, frame):
    global _parar
    _parar = True
    log.info("Señal recibida, deteniendo el simulador...")


# --------------------------------------------------------------------------
# Generación de direcciones
# --------------------------------------------------------------------------

class GeneradorRed:
    """Modela una red corporativa simulada y sus destinos externos."""

    def __init__(self, estado: EstadoIocs, num_equipos: int, aleatorio: random.Random):
        self.rnd = aleatorio
        self.estado = estado
        # Equipos internos: red privada 10.20.0.0/16
        self.equipos = [
            f"10.20.{self.rnd.randint(0, 40)}.{self.rnd.randint(2, 254)}"
            for _ in range(num_equipos)       
        ]
        self.dominios_benignos = self._filtrar_dominios(DOMINIOS_BENIGNOS)
        self.ips_benignas = self._generar_ips_benignas(400)

    
    def _filtrar_dominios(self, candidatos: list[str]) -> list[str]:
        """
        Descarta los dominios que figuren en el estado de indicadores.

        Servicios legítimos de alojamiento y distribución de código aparecen
        con frecuencia en las fuentes de inteligencia, por ser empleados como
        infraestructura de distribución de malware. Emplearlos como tráfico
        benigno invalidaría el ground truth.
        """
        from src.common.normalize import normalizar_host
        limpios, descartados = [], []
        for d in candidatos:
            n = normalizar_host(d)
            if n is None:
                continue
            colision = self.estado.por_host.get(n.host) or (
                self.estado.por_dominio.get(n.dominio_registrado)
                if n.dominio_registrado else None)
            (descartados if colision else limpios).append(d)
        if descartados:
            log.warning("Dominios descartados por figurar como IOC: %s",
                        ", ".join(descartados))
        return limpios

    def _generar_ips_benignas(self, cantidad: int) -> list[str]:
        """
        Genera direcciones públicas que NO figuran entre los indicadores.

        La comprobación es imprescindible: si una IP benigna coincidiese por
        azar con un indicador, el evento se marcaría como legítimo en el
        ground truth pero produciría una alerta, contabilizándose como falso
        positivo cuando en realidad sería una detección correcta.
        """
        resultado: list[str] = []
        intentos = 0
        while len(resultado) < cantidad and intentos < cantidad * 50:
            intentos += 1
            candidata = ipaddress.IPv4Address(self.rnd.randint(0x01000000, 0xDFFFFFFF))
            if not candidata.is_global:
                continue
            texto = str(candidata)
            if texto in self.estado.por_host:
                continue
            resultado.append(texto)
        return resultado

    def equipo(self) -> str:
        return self.rnd.choice(self.equipos)


# --------------------------------------------------------------------------
# Construcción de eventos
# --------------------------------------------------------------------------

class FabricaEventos:
    """Construye eventos de red con su correspondiente ground truth."""

    def __init__(self, estado: EstadoIocs, red: GeneradorRed,
                 aleatorio: random.Random):
        self.estado = estado
        self.red = red
        self.rnd = aleatorio
        self.contador = 0

        # Estratos de indicadores disponibles para la inyección
        self.iocs_ip = estado.hosts_ip
        self.iocs_dominio = estado.hosts_dominio
        self.iocs_con_url = [i for i in estado.por_host.values() if i.get("urls")]

        if not self.iocs_ip:
            raise SystemExit("No hay indicadores de tipo IP en el estado.")
        if not self.iocs_dominio:
            log.warning("No hay indicadores de tipo dominio: L2 y L3 no se ejercitarán")

    def _siguiente_id(self) -> str:
        self.contador += 1
        return f"e-{self.contador:09d}"

    def _base(self, origen: str) -> dict:
        return {
            "event_id": self._siguiente_id(),
            "ts_event": time.time_ns(),
            "source": origen,
            "src_ip": self.red.equipo(),
            "src_port": self.rnd.randint(1024, 65535),
            "proto": "TCP",
        }

    # -- Eventos benignos ------------------------------------------------

    def benigno_firewall(self) -> dict:
        ev = self._base("firewall")
        ev.update({
            "dst_ip": self.rnd.choice(self.red.ips_benignas),
            "dst_port": self.rnd.choice(PUERTOS_WEB),
            "action": "ALLOW" if self.rnd.random() < 0.93 else "DENY",
            "bytes_out": self.rnd.randint(80, 4000),
            "bytes_in": self.rnd.randint(200, 250000),
            "host": None,
            "url": None,
            "ground_truth": {"malicioso": False, "nivel_esperado": None, "ioc_host": None},
        })
        return ev

    def benigno_ids(self) -> dict:
        ev = self._base("ids")
        # CAMBIAR ESTA LÍNEA:
        host = self.rnd.choice(self.red.dominios_benignos)  # <-- Antes decía DOMINIOS_BENIGNOS
        ruta = self.rnd.choice(RUTAS_BENIGNAS)
        ev.update({
            "dst_ip": self.rnd.choice(self.red.ips_benignas),
            "dst_port": self.rnd.choice(PUERTOS_WEB),
            "action": "ALLOW",
            "bytes_out": self.rnd.randint(200, 3000),
            "bytes_in": self.rnd.randint(500, 500000),
            "host": host,
            "url": f"https://{host}{ruta}",
            "ground_truth": {"malicioso": False, "nivel_esperado": None, "ioc_host": None},
        })
        return ev

    # -- Eventos maliciosos ----------------------------------------------

    def malicioso_l1(self) -> dict:
        """Cortafuegos hacia una IP catalogada. Solo detectable por nivel 1."""
        ioc = self.rnd.choice(self.iocs_ip)
        ev = self._base("firewall")
        ev.update({
            "dst_ip": ioc["host"],
            "dst_port": self.rnd.choice([80, 8080, 443, self.rnd.randint(1024, 60000)]),
            "action": "ALLOW",
            "bytes_out": self.rnd.randint(60, 800),
            "bytes_in": self.rnd.randint(1000, 900000),
            "host": None,
            "url": None,
            "ground_truth": {"malicioso": True, "nivel_esperado": "L1",
                             "ioc_host": ioc["host"]},
        })
        return ev

    def malicioso_l2(self) -> dict:
        """
        IDS hacia un host catalogado por nombre.

        En una fracción de los casos se antepone un subdominio no catalogado,
        de modo que la coincidencia solo pueda producirse por dominio
        registrable y no por host exacto. Así se ejercitan ambas variantes
        del nivel 2.
        """
        ioc = self.rnd.choice(self.iocs_dominio)
        host = ioc["host"]
        dominio = ioc.get("dominio_registrado")

        if dominio and self.rnd.random() < 0.30:
            host = f"{self.rnd.choice(['cdn', 'files', 'a1', 'panel'])}.{dominio}"

        ev = self._base("ids")
        ev.update({
            "dst_ip": self.rnd.choice(self.red.ips_benignas),
            "dst_port": self.rnd.choice([80, 443, 8080]),
            "action": "ALLOW",
            "bytes_out": self.rnd.randint(100, 1200),
            "bytes_in": self.rnd.randint(2000, 1500000),
            "host": host,
            "url": f"http://{host}/{self.rnd.choice(['load.php', 'a.exe', 'update.bin'])}",
            "ground_truth": {"malicioso": True, "nivel_esperado": "L2",
                             "ioc_host": ioc["host"]},
        })
        return ev

    def malicioso_l3(self) -> dict:
        """Proxy que registra la URL exacta catalogada."""
        ioc = self.rnd.choice(self.iocs_con_url)
        url = self.rnd.choice(ioc["urls"])
        ev = self._base("ids")
        ev.update({
            "dst_ip": ioc["host"] if ioc.get("es_ip")
                      else self.rnd.choice(self.red.ips_benignas),
            "dst_port": self.rnd.choice([80, 8080]),
            "action": "ALLOW",
            "bytes_out": self.rnd.randint(80, 600),
            "bytes_in": self.rnd.randint(5000, 2000000),
            "host": ioc["host"],
            "url": url,
            "ground_truth": {"malicioso": True, "nivel_esperado": "L3",
                             "ioc_host": ioc["host"]},
        })
        return ev


# --------------------------------------------------------------------------
# Bucle de generación con control de ritmo
# --------------------------------------------------------------------------

_errores = 0


def _callback(err, msg):
    global _errores
    if err is not None:
        _errores += 1


def _generar_uno(fabrica: FabricaEventos, args, rnd, stats) -> dict:
    """Genera un evento según las proporciones configuradas."""
    if rnd.random() < args.malicious_ratio:
        sorteo = rnd.random()
        if sorteo < args.mix_l1:
            evento, nivel = fabrica.malicioso_l1(), "L1"
        elif sorteo < args.mix_l1 + args.mix_l2:
            evento, nivel = fabrica.malicioso_l2(), "L2"
        else:
            evento, nivel = fabrica.malicioso_l3(), "L3"
        stats[nivel] += 1
    else:
        evento = (fabrica.benigno_ids() if rnd.random() < args.ids_ratio
                  else fabrica.benigno_firewall())
        stats["benignos"] += 1
    stats["total"] += 1
    return evento


def simular(productor: Producer, fabrica: FabricaEventos, args) -> dict:
    """
    Genera eventos al ritmo solicitado durante la duración indicada.

    El control de ritmo se basa en un objetivo acumulado: en cada iteración se
    calcula cuántos eventos deberían haberse emitido desde el inicio según la
    tasa objetivo, y se emite la diferencia respecto a los ya emitidos. Este
    esquema es autocorrector y evita el error de cuantización que introduce
    un número entero fijo de eventos por ventana temporal, el cual limitaría
    las tasas alcanzables a múltiplos del inverso de la ventana.
    """
    rnd = fabrica.rnd
    ventana = 0.005
    stats = {"total": 0, "L1": 0, "L2": 0, "L3": 0, "benignos": 0}

    inicio = time.perf_counter()
    fin = inicio + args.duration
    # Límite de ráfaga: impide que una pausa puntual del sistema se compense
    # con una avalancha que distorsionaría la medición de latencia.
    max_rafaga = max(1, int(args.eps * 0.1))

    while not _parar:
        ahora = time.perf_counter()
        if ahora >= fin:
            break

        objetivo = int(args.eps * (ahora - inicio))
        pendientes = min(objetivo - stats["total"], max_rafaga)

        for _ in range(max(0, pendientes)):
            evento = _generar_uno(fabrica, args, rnd, stats)

            if args.dry_run:
                if stats["total"] <= 5:
                    print(json.dumps(evento, ensure_ascii=False))
                continue

            try:
                productor.produce(
                    topic=config.TOPIC_EVENTOS,
                    key=evento["src_ip"].encode("utf-8"),
                    value=json.dumps(evento, ensure_ascii=False).encode("utf-8"),
                    callback=_callback,
                )
            except BufferError:
                productor.poll(0.1)

        if not args.dry_run:
            productor.poll(0)
        time.sleep(ventana)

    fin_generacion = time.perf_counter()
    stats["segundos_generacion"] = fin_generacion - inicio
    stats["eps_generacion"] = stats["total"] / max(stats["segundos_generacion"], 1e-9)

    if not args.dry_run:
        pendientes = productor.flush(60)
        if pendientes:
            log.error("Quedaron %d mensajes sin confirmar", pendientes)

    stats["segundos"] = time.perf_counter() - inicio
    stats["segundos_drenaje"] = stats["segundos"] - stats["segundos_generacion"]
    stats["eps_real"] = stats["total"] / max(stats["segundos"], 1e-9)
    stats["errores"] = _errores
    return stats


def main() -> None:
    p = argparse.ArgumentParser(description="Simulador de eventos de red")
    p.add_argument("--eps", type=int, default=500,
                   help="eventos por segundo objetivo")
    p.add_argument("--duration", type=int, default=60,
                   help="duración de la simulación en segundos")
    p.add_argument("--malicious-ratio", type=float, default=0.03,
                   help="proporción de eventos maliciosos (por defecto 3 %%)")
    p.add_argument("--mix-l1", type=float, default=0.40,
                   help="proporción de maliciosos dirigidos al nivel L1")
    p.add_argument("--mix-l2", type=float, default=0.30,
                   help="proporción de maliciosos dirigidos al nivel L2")
    p.add_argument("--ids-ratio", type=float, default=0.45,
                   help="proporción de eventos benignos procedentes del IDS")
    p.add_argument("--equipos", type=int, default=250,
                   help="número de equipos en la red simulada")
    p.add_argument("--seed", type=int, default=None,
                   help="semilla aleatoria, para reproducibilidad")
    p.add_argument("--dry-run", action="store_true",
                   help="no publica en Kafka; muestra una muestra de eventos")
    args = p.parse_args()

    signal.signal(signal.SIGINT, _manejar_senal)
    signal.signal(signal.SIGTERM, _manejar_senal)

    semilla = args.seed if args.seed is not None else random.randrange(2**31)
    rnd = random.Random(semilla)
    log.info("Semilla aleatoria: %d", semilla)

    log.info("Cargando indicadores desde el topic '%s'...", config.TOPIC_IOCS)
    estado = cargar_estado_iocs(config.KAFKA_BOOTSTRAP, config.TOPIC_IOCS)
    log.info("Estado cargado: %d hosts (%d IP, %d dominio) en %.3f s",
             len(estado), len(estado.hosts_ip), len(estado.hosts_dominio),
             estado.segundos_carga)

    red = GeneradorRed(estado, args.equipos, rnd)
    fabrica = FabricaEventos(estado, red, rnd)

    productor = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "client.id": "event-simulator",
        "linger.ms": 2,          # lote mínimo: prioriza latencia sobre eficiencia
        "batch.size": 32768,
        "acks": 1,               # confirmación solo del líder: máximo rendimiento
        "queue.buffering.max.messages": 500000,
        "compression.type": "lz4",
    })

    log.info("Generando %d EPS durante %d s (maliciosos: %.1f %%)...",
             args.eps, args.duration, args.malicious_ratio * 100)
    stats = simular(productor, fabrica, args)

    print()
    log.info("=== Resultado de la simulación ===")
    log.info("Semilla:              %d", semilla)
    log.info("Eventos generados:    %d", stats["total"])
    log.info("Duración real:        %.2f s", stats["segundos"])
    log.info("Tasa efectiva:        %.1f EPS (objetivo: %d)", stats["eps_real"], args.eps)
    log.info("Benignos:             %d", stats["benignos"])
    log.info("Maliciosos L1 (IP):   %d", stats["L1"])
    log.info("Maliciosos L2 (host): %d", stats["L2"])
    log.info("Maliciosos L3 (URL):  %d", stats["L3"])
    log.info("Total maliciosos:     %d (%.2f %%)",
             stats["L1"] + stats["L2"] + stats["L3"],
             100 * (stats["L1"] + stats["L2"] + stats["L3"]) / max(stats["total"], 1))
    log.info("Errores de entrega:   %d", stats["errores"])
    log.info("Tiempo de generación:  %.2f s (%.1f EPS)",
             stats["segundos_generacion"], stats["eps_generacion"])
    log.info("Tiempo de drenaje:     %.2f s", stats["segundos_drenaje"])


if __name__ == "__main__":
    main()