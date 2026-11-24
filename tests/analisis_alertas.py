#!/usr/bin/env python3
"""
Análisis de las alertas persistidas por el sumidero (bases SQLite).

Para cada ejecución (run_id) registrada en una o varias bases calcula:

  - el número de alertas y la tasa a la que se generó el tráfico;
  - la mediana y el percentil 99 de la latencia extremo a extremo (ms) y el
    percentil 99 de la latencia de correlación (µs), descartando el
    calentamiento;
  - si fue la primera ejecución con tráfico de su sesión de trabajo;
  - la máxima latencia extremo a extremo de cada segundo de tráfico
    (serie de la Figura 7.3);
  - la fracción de la latencia extremo a extremo que corresponde a la
    correlación.

Y, para una ejecución concreta, los indicadores distintos que ejercitó cada
nivel de correlación (Tabla 7.4).

El criterio de calentamiento se aplica sobre las alertas: se descartan las
construidas por el motor (ts_alerta) en los primeros segundos desde la
primera alerta de la ejecución. Es ligeramente distinto del que aplica el
motor, que cuenta desde el primer evento procesado, por lo que las cifras
pueden diferir en unos milisegundos de las del fichero motor_*.json. Los
percentiles usan el mismo criterio que el motor (índice int(q·n)). Con estos
dos criterios, el script reproduce las 54 cifras de la Tabla 7.8 de la memoria.

Las series por segundo (Figura 7.3) y el corte «a partir del segundo 15» se
miden sobre el instante de generación del evento (ts_event), contado desde la
primera alerta de la ejecución.

Solo usa la biblioteca estándar: no necesita Kafka.

Uso:
    python -m tests.analisis_alertas --bd data/alertas_backup.db data/alertas.db \\
        --ejecuciones-previas 0902120207 --ejercitados 0831162002 \\
        --salida docs/resultados/analisis_alertas.txt \\
        --series docs/resultados/series_latencia.json
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
TASAS = (500, 2000, 4000, 8000)
PROPORCION_MALICIOSOS = 0.03
DURACION_TRAFICO = 30.0


def percentil(ordenadas: list[float], q: float) -> float:
    """Mismo criterio que el motor: índice int(q·n) sobre la muestra ordenada."""
    if not ordenadas:
        return float("nan")
    return ordenadas[min(len(ordenadas) - 1, int(q * len(ordenadas)))]


def hora_de_run(run_id: str, anio: int) -> datetime:
    """El identificador de ejecución codifica MMDDhhmmss de su arranque."""
    return datetime.strptime(f"{anio}{run_id}", "%Y%m%d%H%M%S")


def tasa_estimada(alertas: int, duracion: float) -> int:
    """Tasa de generación más próxima a la que explica el número de alertas."""
    bruta = alertas / (PROPORCION_MALICIOSOS * duracion)
    return min(TASAS, key=lambda t: abs(t - bruta))


def leer(bases: list[Path]) -> dict[str, list[tuple]]:
    filas: dict[str, list[tuple]] = defaultdict(list)
    for bd in bases:
        con = sqlite3.connect(f"file:{bd}?mode=ro", uri=True)
        for fila in con.execute(
                "SELECT run_id, ts_event, ts_alerta, latencia_correlacion_us, latencia_e2e_us, "
                "nivel, ioc_host, url FROM alertas"):
            filas[fila[0]].append(fila[1:])
        con.close()
    return filas


def analizar_ejecucion(filas: list[tuple], calentamiento: float) -> dict:
    t0 = min(f[0] for f in filas)                      # ts_event de la primera alerta (ns)
    t0_alerta = min(f[1] for f in filas)               # ts_alerta de la primera alerta (ns)
    utiles = [f for f in filas if f[1] >= t0_alerta + calentamiento * 1e9]
    e2e = sorted(f[3] / 1000 for f in utiles)          # ms
    corr = sorted(f[2] for f in utiles)                # µs
    fraccion = sorted(f[2] / f[3] for f in utiles if f[3])
    por_segundo: dict[int, float] = defaultdict(float)
    for f in filas:
        s = int((f[0] - t0) / 1e9)
        por_segundo[s] = max(por_segundo[s], f[3] / 1000)
    desde15 = sorted(f[3] / 1000 for f in filas if f[0] >= t0 + 15e9)
    return {
        "alertas": len(filas),
        "muestras": len(utiles),
        "p50_ms": percentil(e2e, 0.50),
        "p99_ms": percentil(e2e, 0.99),
        "max_ms": e2e[-1] if e2e else float("nan"),
        "p50_corr_us": percentil(corr, 0.50),
        "p99_corr_us": percentil(corr, 0.99),
        "fraccion_mediana": percentil(fraccion, 0.50),
        "fraccion_p99": percentil(fraccion, 0.99),
        "fraccion_max": fraccion[-1] if fraccion else float("nan"),
        "p50_desde15_ms": percentil(desde15, 0.50),
        "p99_desde15_ms": percentil(desde15, 0.99),
        "max_por_segundo_ms": [[s + 0.5, round(v, 1)] for s, v in sorted(por_segundo.items())],
    }


def ejercitados(filas: list[tuple]) -> dict:
    por_nivel: dict[str, set] = defaultdict(set)
    urls, hosts_l3 = set(), set()
    for _, _, _, _, nivel, ioc_host, url in filas:
        por_nivel[nivel].add(ioc_host)
        if nivel == "L3":
            urls.add(url)
            hosts_l3.add(ioc_host)
    return {"L1": len(por_nivel["L1"]), "L2": len(por_nivel["L2"]), "L3_urls": len(urls),
            "L3_hosts": len(hosts_l3)}


def miles(x: float, decimales: int = 0) -> str:
    """Formato español: punto de miles y coma decimal."""
    texto = f"{x:,.{decimales}f}"
    return texto.replace(",", "X").replace(".", ",").replace("X", ".")


def main() -> None:
    p = argparse.ArgumentParser(description="Análisis de las alertas persistidas")
    p.add_argument("--bd", nargs="+", default=["data/alertas_backup.db", "data/alertas.db"],
                   help="bases SQLite del sumidero (rutas relativas a la raíz del proyecto)")
    p.add_argument("--anio", type=int, default=2026, help="año de las ejecuciones (el run_id no lo incluye)")
    p.add_argument("--calentamiento", type=float, default=5.0, help="segundos iniciales descartados")
    p.add_argument("--umbral-sesion", type=float, default=2.0,
                   help="horas sin tráfico a partir de las cuales empieza una sesión nueva")
    p.add_argument("--ejecuciones-previas", nargs="*", default=[],
                   help="run_id con tráfico pero sin alertas en estas bases (p. ej. la prueba sin generador)")
    p.add_argument("--ejercitados", default=None, help="run_id para la tabla de indicadores ejercitados")
    p.add_argument("--salida", default=None, help="fichero de texto con el informe")
    p.add_argument("--series", default=None, help="fichero JSON con los resultados y las series por segundo")
    args = p.parse_args()

    bases = [RAIZ / b for b in args.bd]
    for b in bases:
        if not b.exists():
            raise SystemExit(f"No existe la base {b}")
    datos = leer(bases)
    runs = sorted(datos, key=lambda r: hora_de_run(r, args.anio))

    # sesiones: se consideran todas las ejecuciones con tráfico, también las que no dejaron alertas aquí
    trafico = sorted(set(runs) | set(args.ejecuciones_previas), key=lambda r: hora_de_run(r, args.anio))
    primera = {}
    anterior = None
    for r in trafico:
        h = hora_de_run(r, args.anio)
        primera[r] = anterior is None or (h - anterior) > timedelta(hours=args.umbral_sesion)
        anterior = h

    resultados = {}
    for r in runs:
        res = analizar_ejecucion(datos[r], args.calentamiento)
        res["tasa"] = tasa_estimada(res["alertas"], DURACION_TRAFICO)
        res["primera_de_sesion"] = primera[r]
        res["hora"] = hora_de_run(r, args.anio).strftime("%d/%m %H:%M")
        resultados[r] = res

    L = ["# Análisis de las alertas persistidas", ""]
    L.append("Bases: " + ", ".join(args.bd))
    L.append(f"Calentamiento descartado: alertas construidas en los primeros {args.calentamiento:g} s "
             "desde la primera alerta de cada ejecución")
    L.append(f"Sesión nueva: más de {args.umbral_sesion:g} h sin tráfico"
             + (f" (tráfico adicional considerado: {', '.join(args.ejecuciones_previas)})"
                if args.ejecuciones_previas else ""))
    L.append("")
    L.append("## Latencia por ejecución (Tabla 7.8)")
    L.append("")
    L.append("| Ejecución | run_id | Tasa (EPS) | Alertas | Primera de la sesión | p50 (ms) | p99 (ms) | "
             "p99 de la correlación (µs) |")
    L.append("|---|---|---|---|---|---|---|---|")
    for r in runs:
        x = resultados[r]
        L.append(f"| {x['hora']} | {r} | {miles(x['tasa'])} | {miles(x['alertas'])} | "
                 f"{'Sí' if x['primera_de_sesion'] else 'No'} | {miles(x['p50_ms'])} | {miles(x['p99_ms'])} | "
                 f"{miles(x['p99_corr_us'])} |")
    L.append("")
    L.append("## Fracción de la latencia extremo a extremo debida a la correlación")
    L.append("")
    L.append("| run_id | Tasa (EPS) | Mediana | Percentil 99 | Máximo |")
    L.append("|---|---|---|---|---|")
    for r in runs:
        x = resultados[r]
        L.append(f"| {r} | {miles(x['tasa'])} | {100 * x['fraccion_mediana']:.3f} % | "
                 f"{100 * x['fraccion_p99']:.2f} % | {100 * x['fraccion_max']:.1f} % |")
    L.append("")
    L.append("## Latencia a partir del segundo 15 (ejecuciones con episodio inicial)")
    L.append("")
    L.append("| run_id | p50 completa (ms) | p50 desde el s15 (ms) | p99 completa (ms) | p99 desde el s15 (ms) |")
    L.append("|---|---|---|---|---|")
    for r in runs:
        x = resultados[r]
        if x["primera_de_sesion"]:
            L.append(f"| {r} | {miles(x['p50_ms'])} | {miles(x['p50_desde15_ms'])} | {miles(x['p99_ms'])} | "
                     f"{miles(x['p99_desde15_ms'])} |")
    if args.ejercitados:
        if args.ejercitados not in datos:
            raise SystemExit(f"La ejecución {args.ejercitados} no está en las bases indicadas")
        e = ejercitados(datos[args.ejercitados])
        L.append("")
        L.append(f"## Indicadores ejercitados en la ejecución {args.ejercitados} (Tabla 7.4)")
        L.append("")
        L.append(f"- Indicadores IP distintos (L1): {miles(e['L1'])}")
        L.append(f"- Indicadores de dominio distintos (L2): {miles(e['L2'])}")
        L.append(f"- URLs distintas (L3): {miles(e['L3_urls'])} (de {miles(e['L3_hosts'])} hosts)")
        resultados["_ejercitados"] = {"run": args.ejercitados, **e}
    texto = "\n".join(L) + "\n"
    print(texto)
    if args.salida:
        destino = RAIZ / args.salida
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(texto, encoding="utf-8")
        print(f"[OK] Informe guardado en {args.salida}")
    if args.series:
        destino = RAIZ / args.series
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(json.dumps(resultados, ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"[OK] Series guardadas en {args.series}")


if __name__ == "__main__":
    sys.exit(main())
