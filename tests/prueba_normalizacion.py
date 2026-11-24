#!/usr/bin/env python3
"""
Prueba de la función de normalización con los casos de la Tabla 4.5 de la
memoria y algunos adicionales.

No necesita Kafka: solo importa src.common.normalize (y, por tanto,
tldextract con su lista de sufijos incluida en el paquete).

Uso:
    python -m tests.prueba_normalizacion
    python -m tests.prueba_normalizacion --salida docs/resultados/prueba_normalizacion.txt

Termina con código 1 si algún caso no da el resultado esperado.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.normalize import normalizar_host  # noqa: E402

RAIZ = Path(__file__).resolve().parents[1]

# (entrada, host esperado, dominio registrable esperado, qué se comprueba)
CASOS = [
    # Tabla 4.5
    ("http://EVIL.COM/x.exe", "evil.com", "evil.com", "Pasar a minúsculas"),
    ("evil.com:8080", "evil.com", "evil.com", "Quitar el puerto"),
    ("user:clave@evil.com", "evil.com", "evil.com", "Quitar credenciales"),
    ("evil.com.", "evil.com", "evil.com", "Quitar el punto final"),
    ("http://185.220.101.5/bin.sh", "185.220.101.5", None, "Reconocer que es una IP"),
    ("http://[2001:db8::1]/p", "2001:db8::1", None, "Quitar corchetes de IPv6"),
    ("münchen.de", "xn--mnchen-3ya.de", "xn--mnchen-3ya.de", "Conversión de IDN a punycode"),
    ("a.b.evil.co.uk", "a.b.evil.co.uk", "evil.co.uk", "Extraer el dominio registrable"),
    ("pub-5188043a98ed4134bdbf1227691455ca.r2.dev", "pub-5188043a98ed4134bdbf1227691455ca.r2.dev", "r2.dev",
     "Sufijo privado no reconocido"),
    # adicionales (prueba original de la iteración 1 y apartado 4.4.3)
    ("http://EVIL.com:8080/x.exe", "evil.com", "evil.com", "Mayúsculas y puerto en una URL"),
    ("user:pass@evil.com", "evil.com", "evil.com", "Credenciales"),
    ("http://xn--n3h.com/", "xn--n3h.com", "xn--n3h.com", "Dominio ya en punycode"),
    ("faß.de", "fass.de", "fass.de", "IDNA 2003: ß se convierte en ss"),
]


def main() -> int:
    p = argparse.ArgumentParser(description="Prueba de la normalización de hosts")
    p.add_argument("--salida", default=None, help="fichero de texto con el resultado")
    args = p.parse_args()

    lineas = ["# Prueba de normalización de hosts", "",
              f"{'Entrada':<46} {'Host canónico':<46} {'Dominio registrable':<22} Resultado  Qué se comprueba"]
    fallos = 0
    for entrada, host, dominio, que in CASOS:
        r = normalizar_host(entrada)
        obtenido = (r.host, r.dominio_registrado) if r else (None, None)
        ok = obtenido == (host, dominio)
        fallos += not ok
        lineas.append(f"{entrada:<46} {str(obtenido[0]):<46} {str(obtenido[1]):<22} "
                      f"{'OK' if ok else 'FALLO':<10} {que}")
        if not ok:
            lineas.append(f"    esperado: host={host} dominio={dominio}")
    lineas += ["", f"Casos: {len(CASOS)} | correctos: {len(CASOS) - fallos} | fallos: {fallos}"]
    texto = "\n".join(lineas) + "\n"
    print(texto)
    if args.salida:
        destino = RAIZ / args.salida
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(texto, encoding="utf-8")
        print(f"[OK] Guardado en {args.salida}")
    return 1 if fallos else 0


if __name__ == "__main__":
    sys.exit(main())
