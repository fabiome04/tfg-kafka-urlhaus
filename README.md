# Correlación en tiempo real de eventos de red con indicadores de URLhaus sobre Apache Kafka

Código, configuración y evidencias del Trabajo de Fin de Grao. La memoria describe la versión etiquetada
`v1.0-memoria`; su Anexo A relaciona cada tabla y figura con su fichero de este repositorio.

## Componentes

| Componente | Módulo | Función |
|---|---|---|
| Ingestor | `src/ingestor/ioc_ingestor.py` | Descarga el feed de URLhaus, normaliza y agrega por host y publica en el topic compactado `iocs` |
| Simulador | `src/simulator/event_simulator.py` | Genera tráfico sintético de cortafuegos e IDS con verdad de referencia (`ground_truth`) |
| Motor | `src/engine/enrichment_engine.py` | Correlaciona cada evento con los indicadores (niveles L3, L2 y L1) y publica alertas enriquecidas |
| Sumidero | `src/sink/alert_sink.py` | Persiste las alertas en SQLite y genera informes |
| Evaluador | `tests/evaluar_deteccion.py` | Calcula la matriz de confusión de una ejecución (solo pruebas) |

## Estructura

```
config/              .env.example (la clave de URLhaus no se incluye)
docker/              docker-compose.yml y creación de los topics
src/                 componentes del sistema
tests/               evaluación, análisis y pruebas
scripts/             campaña de pruebas, captura del entorno y figuras
docs/resultados/     evidencias de la campaña B; campana_a/ (campaña A, extraída del commit 8f5b2da) y preliminares/
docs/figuras/        figuras 7.1 a 7.3, regeneradas con scripts/figuras.py
docs/                bitácora, entorno (entorno_base.txt del 21 de agosto y entorno.txt) y manifiesto de la copia del 7 de septiembre
data/                bases de alertas: alertas_backup.db (hasta el 27 de agosto) y alertas.db (campaña B y prueba del 2 de septiembre)
```

## Requisitos

Ubuntu 24.04 con Docker Engine y el complemento Compose, y Python 3.12.

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp config/.env.example config/.env      # la clave solo hace falta para descargar un feed nuevo
cd docker && docker compose up -d && cd ..
```

## Datos que no se incluyen

- **Instantánea del feed** (`data/snapshot_pruebas_finales.csv`): los términos de uso de abuse.ch no permiten
  redistribuirla con seguridad. Su resumen SHA-256 es
  `4bfa74412de65077482fda09a53c10bc1eb80b63ab04cf651633bccbee2a9336`; con ella y la semilla 42 el simulador
  genera exactamente la misma secuencia de eventos.
- **Clave de URLhaus** (`config/.env`) y **datos internos del broker** (`docker/kafka-data/`).

## Reproducir la campaña B

`./scripts/campana_pruebas.sh` recrea los topics, congela el feed, ejecuta la ingesta, el barrido de tasas y la
evaluación, y deja los resultados en `docs/resultados/`. Borra `data/alertas.db` al empezar: ejecútalo en un clon
limpio.

## Análisis y figuras (no necesitan Kafka)

```bash
python -m tests.prueba_normalizacion --salida docs/resultados/prueba_normalizacion.txt
python -m tests.analisis_alertas --bd data/alertas_backup.db data/alertas.db \
    --ejecuciones-previas 0902120207 --ejercitados 0831162002 \
    --salida docs/resultados/analisis_alertas.txt --series docs/resultados/series_latencia.json
python scripts/figuras.py --salida docs/figuras
./scripts/capturar_entorno.sh docs/entorno.txt
```

`tests/analisis_alertas.py` reproduce las cifras de las Tablas 7.4 y 7.8 de la memoria.

## Historial

| Etiqueta | Contenido |
|---|---|
| `campana-a` | Código y resultados de la campaña A (26 de agosto, commit `8f5b2da`) |
| `campana-b` | Código y resultados de la campaña B (31 de agosto) y de la prueba sin generador (2 de septiembre) |
| `v1.0-memoria` | Versión descrita en la memoria: añade los scripts de análisis, la prueba de normalización y las figuras |
