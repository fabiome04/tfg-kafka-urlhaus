"""
Normalización de hosts e indicadores.

Este módulo es el punto único de verdad sobre cómo se transforma una URL o un
host en la clave de correlación del sistema. Es CRÍTICO que el ingestor de IOCs
y el motor de enriquecimiento usen exactamente la misma función: si cada
componente normalizase de forma distinta, se producirían falsos negativos
silenciosos (el indicador estaría en el estado, pero con una clave que el
evento nunca generaría).

Casos contemplados:
  - URL completa frente a host suelto
  - Mayúsculas y minúsculas
  - Puerto explícito (evil.com:8080)
  - Credenciales en la URL (user:pass@evil.com)
  - Punto final del FQDN (evil.com.)
  - Direcciones IPv4 e IPv6 (con y sin corchetes)
  - Dominios internacionalizados (IDN), convertidos a punycode
"""
from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from urllib.parse import urlsplit
import tldextract
from functools import lru_cache

# suffix_list_urls=() fuerza el uso de la lista de sufijos incluida en el
# paquete, sin descargas en tiempo de ejecución. Garantiza reproducibilidad
# y evita que un fallo de red altere el comportamiento de la normalización.
_EXTRACTOR = tldextract.TLDExtract(suffix_list_urls=())


@dataclass(frozen=True)
class HostNormalizado:
    """Resultado de normalizar un host o una URL."""

    host: str  # clave de correlación (minúsculas, sin puerto)
    es_ip: bool  # True si el host es una dirección IP literal
    dominio_registrado: str | None  # p. ej. evil.co.uk a partir de a.b.evil.co.uk

    def as_dict(self) -> dict:
        return {
            "host": self.host,
            "es_ip": self.es_ip,
            "dominio_registrado": self.dominio_registrado,
        }


@lru_cache(maxsize=50_000)
def normalizar_host(valor: str | None) -> HostNormalizado | None:
    """
    Normaliza una URL o un host y devuelve su forma canónica.

    Devuelve None si la entrada está vacía o no contiene un host utilizable.
    """
    if not valor:
        return None

    texto = valor.strip()
    if not texto:
        return None

    # Si no parece una URL, le añadimos un esquema ficticio para que urlsplit
    # interprete el valor como autoridad y no como ruta.
    if "://" not in texto:
        texto = "//" + texto

    try:
        partes = urlsplit(texto if texto.startswith("//") else texto)
        host_bruto = partes.hostname  # urlsplit ya descarta credenciales y puerto
    except ValueError:
        return None

    if not host_bruto:
        return None

    # urlsplit devuelve el host en minúsculas y sin corchetes en IPv6,
    # pero normalizamos de forma explícita por robustez.
    host = host_bruto.strip().strip("[]").rstrip(".").lower()
    if not host:
        return None

    # ¿Es una dirección IP literal?
    try:
        ip = ipaddress.ip_address(host)
        return HostNormalizado(host=str(ip), es_ip=True, dominio_registrado=None)
    except ValueError:
        pass

    # Dominios internacionalizados -> punycode, para que la comparación sea
    # byte a byte con lo que aparecería en un log de red.
    try:
        host = host.encode("idna").decode("ascii")
    except (UnicodeError, UnicodeDecodeError):
        pass  # host con caracteres no convertibles: se conserva tal cual

    extraido = _EXTRACTOR(host)
    dominio = extraido.registered_domain or None

    return HostNormalizado(host=host, es_ip=False, dominio_registrado=dominio)


def host_de_url(url: str | None) -> str | None:
    """Atajo: devuelve solo la cadena del host normalizado, o None."""
    resultado = normalizar_host(url)
    return resultado.host if resultado else None


@lru_cache(maxsize=50_000)
def normalizar_url(url: str | None) -> str | None:
    """
    Normaliza una URL completa para la comparación de nivel 3 (coincidencia
    exacta de URL). Se limita a normalizar esquema y host, conservando la ruta
    tal cual: en una URL de distribución de malware la ruta distingue
    mayúsculas y minúsculas y no debe alterarse.
    """
    if not url:
        return None
    try:
        partes = urlsplit(url.strip())
    except ValueError:
        return None

    if not partes.hostname:
        return None

    host = normalizar_host(partes.hostname)
    if not host:
        return None

    esquema = (partes.scheme or "http").lower()
    puerto = f":{partes.port}" if partes.port else ""
    ruta = partes.path or "/"
    consulta = f"?{partes.query}" if partes.query else ""
    return f"{esquema}://{host.host}{puerto}{ruta}{consulta}"