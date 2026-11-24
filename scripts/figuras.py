#!/usr/bin/env python3
"""
Figuras de resultados de la memoria.

  - Figura 7.1: tasa objetivo y tasa alcanzada en las campañas A y B.
  - Figura 7.2: latencia extremo a extremo frente a la tasa, con el modelo del lote.
  - Figura 7.3: máxima latencia extremo a extremo de cada segundo de tráfico.

Datos de entrada:
  - campaña A: docs/resultados/campana_a/ (motor_*eps.json, simulador_motor_*eps.txt)
  - campaña B: docs/resultados/ (motor_*eps.json, simulador_*eps.txt)
  - series por segundo: salida --series de tests/analisis_alertas.py

Uso:
    python scripts/figuras.py --salida docs/figuras
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

RAIZ = Path(__file__).resolve().parents[1]
TASAS = [500, 2000, 4000, 8000]
GRIS, AZUL_CLARO, AZUL, AZUL_OSCURO, NARANJA = "#c6c6c6", "#6fa8dc", "#2f75b5", "#1f4e79", "#c55a11"
MILES = FuncFormatter(lambda x, _: f"{x:,.0f}".replace(",", "."))
LOTE, ESPERA_MAX = 500, 0.2


def tasa_alcanzada(ruta: Path) -> float | None:
    if not ruta.exists():
        return None
    m = re.search(r"Tasa efectiva:\s*([\d.]+)", ruta.read_text(encoding="utf-8", errors="replace"))
    return float(m.group(1)) if m else None


def vaciado(ruta: Path) -> float | None:
    if not ruta.exists():
        return None
    m = re.search(r"Tiempo de drenaje:\s*([\d.]+)", ruta.read_text(encoding="utf-8", errors="replace"))
    return float(m.group(1)) if m else None


def latencias(ruta: Path) -> tuple[float, float] | None:
    if not ruta.exists():
        return None
    e2e = json.loads(ruta.read_text(encoding="utf-8")).get("latencia_e2e_us") or {}
    return (e2e["p50"] / 1000, e2e["p99"] / 1000) if e2e else None


def modelo_mediana(tasa: int) -> float:
    return 1000 * min(ESPERA_MAX, LOTE / tasa) / 2


def estilo(ax, titulo: str) -> None:
    ax.set_title(titulo, fontweight="bold")
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#e6e6e6")
    ax.set_axisbelow(True)


def figura_tasas(dir_a: Path, dir_b: Path, salida: Path) -> None:
    a = [tasa_alcanzada(dir_a / f"simulador_motor_{t}eps.txt") for t in TASAS]
    b = [tasa_alcanzada(dir_b / f"simulador_{t}eps.txt") for t in TASAS]
    x = range(len(TASAS))
    fig, ax = plt.subplots(figsize=(8, 4.8), dpi=200)
    ax.bar([i - 0.27 for i in x], TASAS, 0.27, color=GRIS, label="Tasa objetivo")
    ax.bar(list(x), [v or 0 for v in a], 0.27, color=AZUL_CLARO, label="Alcanzada, campaña A (26-ago)")
    ax.bar([i + 0.27 for i in x], [v or 0 for v in b], 0.27, color=AZUL_OSCURO, label="Alcanzada, campaña B (31-ago)")
    if b[-1]:
        vb = vaciado(dir_b / f"simulador_{TASAS[-1]}eps.txt") or 0
        ax.annotate(f"B: {b[-1]:,.0f} EPS\n(vaciado de cola: {vb:.2f} s)".replace(",", "X").replace(".", ",")
                    .replace("X", "."), xy=(3.27, b[-1]), xytext=(2.0, 7000), color=NARANJA,
                    arrowprops={"arrowstyle": "->", "color": NARANJA})
    ax.set_xticks(list(x), [f"{t:,}".replace(",", ".") for t in TASAS])
    ax.yaxis.set_major_formatter(MILES)
    ax.set_xlabel("Tasa objetivo (eventos por segundo)")
    ax.set_ylabel("Eventos por segundo")
    ax.legend(frameon=False, loc="upper left")
    estilo(ax, "A 8.000 EPS, la campaña A alcanzó la tasa objetivo y la B no")
    fig.tight_layout()
    fig.savefig(salida / "figura_7_1_tasas.png")
    plt.close(fig)


def figura_latencia(dir_a: Path, dir_b: Path, salida: Path) -> None:
    fig, ax = plt.subplots(figsize=(8, 4.8), dpi=200)
    ax.plot(TASAS, [modelo_mediana(t) for t in TASAS], "--", color="gray", lw=2, label="Modelo del lote (mediana prevista)")
    for nombre, carpeta, patron, color, marca in (("A", dir_a, "motor_{t}eps.json", AZUL, "o"),
                                                  ("B", dir_b, "motor_{t}eps.json", NARANJA, "s")):
        datos = [latencias(carpeta / patron.format(t=t)) for t in TASAS]
        if not all(datos):
            continue
        ax.plot(TASAS, [d[0] for d in datos], "-", marker=marca, color=color, lw=2, label=f"Campaña {nombre}, mediana")
        ax.plot(TASAS, [d[1] for d in datos], ":", marker=marca, mfc="white", color=color,
                label=f"Campaña {nombre}, percentil 99")
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(MILES)
    ax.set_xticks(TASAS, [f"{t:,}".replace(",", ".") for t in TASAS])
    ax.set_xlabel("Tasa objetivo (eventos por segundo)")
    ax.set_ylabel("Latencia extremo a extremo (ms, escala log.)")
    ax.legend(frameon=False, loc="upper left", fontsize=9)
    estilo(ax, "La campaña A sigue el modelo del lote; la B se aparta ya a 500 EPS")
    fig.tight_layout()
    fig.savefig(salida / "figura_7_2_latencia.png")
    plt.close(fig)


def figura_series(series: Path, salida: Path) -> None:
    datos = json.loads(series.read_text(encoding="utf-8"))
    izquierda = [("0826165204", "26 ago 16:52 (campaña A)", AZUL, "-"),
                 ("0826141301", "26 ago 14:13, primera de la sesión", "#7f6000", "--"),
                 ("0827155145", "27 ago 15:51, primera de la sesión", "#bf9000", "--"),
                 ("0831161635", "31 ago 16:16 (campaña B), primera de la sesión", NARANJA, "-")]
    derecha = [("0826165416", "4.000 EPS, campaña A", AZUL, "-"), ("0826165522", "8.000 EPS, campaña A", AZUL, "--"),
               ("0831161848", "4.000 EPS, campaña B", NARANJA, "-"), ("0831162002", "8.000 EPS, campaña B", NARANJA, "--")]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 5), dpi=200, sharey=True)
    for ax, grupo, titulo in ((ax1, izquierda, "500 EPS: episodio al inicio de la primera ejecución de cada sesión"),
                              (ax2, derecha, "4.000 y 8.000 EPS: episodio y acumulación solo en la campaña B")):
        ax.axvspan(0, 5, color="#eeeeee")
        for run, etiqueta, color, linea in grupo:
            if run not in datos:
                continue
            serie = datos[run]["max_por_segundo_ms"][1:-1]   # el primer y el último segundo están incompletos
            ax.plot([s for s, _ in serie], [v for _, v in serie], linea, color=color, label=etiqueta)
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(MILES)
        ax.set_xlabel("Segundos desde el inicio del tráfico")
        ax.legend(frameon=False, fontsize=8, loc="lower center", bbox_to_anchor=(0.5, -0.38), ncol=2)
        estilo(ax, titulo)
        ax.title.set_fontsize(10)
    ax1.axhline(200, ls=":", color="gray")
    ax1.set_ylabel("Latencia extremo a extremo máxima\npor segundo (ms, escala log.)")
    fig.tight_layout()
    fig.savefig(salida / "figura_7_3_series.png", bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    p = argparse.ArgumentParser(description="Figuras de resultados")
    p.add_argument("--campana-a", default="docs/resultados/campana_a")
    p.add_argument("--campana-b", default="docs/resultados")
    p.add_argument("--series", default="docs/resultados/series_latencia.json")
    p.add_argument("--salida", default="docs/figuras")
    args = p.parse_args()
    salida = RAIZ / args.salida
    salida.mkdir(parents=True, exist_ok=True)
    figura_tasas(RAIZ / args.campana_a, RAIZ / args.campana_b, salida)
    figura_latencia(RAIZ / args.campana_a, RAIZ / args.campana_b, salida)
    if (RAIZ / args.series).exists():
        figura_series(RAIZ / args.series, salida)
    print(f"[OK] Figuras guardadas en {args.salida}")


if __name__ == "__main__":
    main()
