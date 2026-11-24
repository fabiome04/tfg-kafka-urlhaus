#!/usr/bin/env bash
#
# Campaña de pruebas reproducible del prototipo Kafka + URLhaus.
#
# Ejecuta la secuencia completa descrita en el apartado 7.1 de la memoria:
# limpieza del estado, congelación del feed, poblado del topic de indicadores,
# caracterización del conjunto, barrido de tasas y evaluación de la detección.
#
# Requisitos previos:
#   - Entorno virtual activado (source venv/bin/activate)
#   - Contenedores en marcha (cd docker && docker compose up -d)
#
# Uso:
#   ./scripts/campana_pruebas.sh
#   ./scripts/campana_pruebas.sh --sin-limpiar    (reaprovecha los topics)
#
set -euo pipefail

# --------------------------------------------------------------------------
# Parámetros de la campaña
# --------------------------------------------------------------------------
SEMILLA=42
TASAS=(500 2000 4000 8000)
DURACION_TRAFICO=30       # segundos de inyección de eventos
DURACION_MOTOR=60         # ventana total del motor (incluye espera previa)
ESPERA_ESTABILIZACION=15  # apartado 7.3.1: el grupo de consumo debe asentarse
CALENTAMIENTO=5           # segundos iniciales cuyas muestras se descartan
REHIDRATACIONES=8         # repeticiones para la media +- desviación

# --------------------------------------------------------------------------
# Preparación
# --------------------------------------------------------------------------
cd "$(dirname "$0")/.."
RES="docs/resultados"
SNAPSHOT_CONGELADO="data/snapshot_pruebas_finales.csv"

LIMPIAR=1
[[ "${1:-}" == "--sin-limpiar" ]] && LIMPIAR=0

log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

kt() { ( cd docker && docker compose exec -T kafka \
         /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@" ); }
koff() { ( cd docker && docker compose exec -T kafka \
           /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 "$@" ); }

python -c "import confluent_kafka" 2>/dev/null || {
    echo "ERROR: activa el entorno virtual primero (source venv/bin/activate)"; exit 1; }

[[ -f "$SNAPSHOT_CONGELADO" ]] || {
    echo "ERROR: no existe $SNAPSHOT_CONGELADO"; exit 1; }

mkdir -p "$RES" "$RES/preliminares"

# --------------------------------------------------------------------------
# Fase 0: verificación de que los parches compilan
# --------------------------------------------------------------------------
log "Fase 0 - Comprobando que el código compila"
python -m compileall -q src tests
echo "  Sin errores de sintaxis."

# --------------------------------------------------------------------------
# Fase 1: limpieza del estado acumulado
# --------------------------------------------------------------------------
if [[ $LIMPIAR -eq 1 ]]; then
    log "Fase 1 - Limpiando el estado de ejecuciones anteriores"

    # Los resultados preliminares son evidencia de los apartados 6.4.3 y 7.2.1:
    # se conservan, no se borran.
    for f in simulador_500eps_precorreccion.txt motor_500eps_precontaminacion.json; do
        [[ -f "$RES/$f" ]] && mv -v "$RES/$f" "$RES/preliminares/" || true
    done

    # El estado de deduplicación DEBE borrarse: si se conserva, el ingestor
    # considerará que nada ha cambiado y no publicará en el topic recreado.
    rm -fv data/estado_ingestor.json data/alertas.db

    echo "  Eliminando y recreando los topics..."
    kt --delete --topic iocs    2>/dev/null || true
    kt --delete --topic eventos 2>/dev/null || true
    kt --delete --topic alertas 2>/dev/null || true
    sleep 10
    ( cd docker && ./crear_topics.sh )
fi

kt --describe > "$RES/topics_describe.txt"
echo "  Configuración de los topics guardada."

# --------------------------------------------------------------------------
# Fase 2: congelación del feed
# --------------------------------------------------------------------------
log "Fase 2 - Congelando el feed"
cp -v "$SNAPSHOT_CONGELADO" data/urlhaus_snapshot.csv
sha256sum data/urlhaus_snapshot.csv | tee "$RES/snapshot_sha256.txt"
echo "  A partir de aquí todo se ejecuta con --offline: el conjunto no varía."

# --------------------------------------------------------------------------
# Fase 3: poblado del topic de indicadores y publicación diferencial
# --------------------------------------------------------------------------
log "Fase 3 - Ingesta de indicadores (dos ciclos sobre idéntica entrada)"

python -m src.ingestor.ioc_ingestor --offline --once \
    > "$RES/ingestor_ciclo1.txt" 2>&1
cat "$RES/ingestor_ciclo1.txt"

python -m src.ingestor.ioc_ingestor --offline --once \
    > "$RES/ingestor_ciclo2.txt" 2>&1
cat "$RES/ingestor_ciclo2.txt"

log "Fase 3b - Validación del mecanismo de tombstone"
python - <<'PY'
import json, pathlib
ruta = pathlib.Path("data/estado_ingestor.json")
estado = json.loads(ruta.read_text(encoding="utf-8"))
estado["host-ficticio-tfg.invalid"] = "0" * 16
ruta.write_text(json.dumps(estado, ensure_ascii=False), encoding="utf-8")
print("  Host ficticio inyectado en el estado local.")
PY
python -m src.ingestor.ioc_ingestor --offline --once \
    > "$RES/prueba_tombstone.txt" 2>&1
cat "$RES/prueba_tombstone.txt"

# --------------------------------------------------------------------------
# Fase 4: caracterización del conjunto y tiempo de rehidratación
# --------------------------------------------------------------------------
log "Fase 4 - Perfil del conjunto de indicadores"
python -m tests.estadisticas_iocs --salida "$RES/perfil_iocs.md" \
    > "$RES/rehidratacion.txt" 2>&1
head -8 "$RES/rehidratacion.txt"

log "Fase 4b - Tiempo de rehidratación ($REHIDRATACIONES repeticiones)"
: > "$RES/rehidratacion_series.txt"
for i in $(seq 1 "$REHIDRATACIONES"); do
    python -m tests.estadisticas_iocs --salida /tmp/perfil_descartable.md 2>&1 \
        | sed -n 's/.*Tiempo de arranque: *\([0-9.]*\) s.*/\1/p' \
        | tee -a "$RES/rehidratacion_series.txt"
done
python - <<'PY'
import statistics, pathlib
v = [float(x) for x in
     pathlib.Path("docs/resultados/rehidratacion_series.txt").read_text().split()]
linea = (f"n={len(v)}  media={statistics.fmean(v):.3f} s  "
         f"desv={statistics.stdev(v):.3f} s  "
         f"rango={min(v):.3f}-{max(v):.3f} s")
print("  " + linea)
pathlib.Path("docs/resultados/rehidratacion_resumen.txt").write_text(linea + "\n")
PY

# --------------------------------------------------------------------------
# Fase 5: barrido de tasas
# --------------------------------------------------------------------------
: > "$RES/run_ids.txt"

for EPS in "${TASAS[@]}"; do
    E="${EPS}eps"
    log "Fase 5 - Barrido a $EPS EPS"

    # El motor arranca primero y espera a que el grupo de consumo se asiente.
    # Un grupo distinto por tasa evita heredar desplazamientos confirmados.
    python -m src.engine.enrichment_engine \
        --duracion "$DURACION_MOTOR" \
        --inactividad 0 \
        --calentamiento "$CALENTAMIENTO" \
        --grupo "motor-$E" \
        --salida "$RES/motor_$E.json" \
        > "$RES/motor_$E.txt" 2>&1 &
    PID_MOTOR=$!

    echo "  Motor arrancado (PID $PID_MOTOR). Esperando ${ESPERA_ESTABILIZACION}s..."
    sleep "$ESPERA_ESTABILIZACION"

    python -m src.simulator.event_simulator \
        --eps "$EPS" --duration "$DURACION_TRAFICO" --seed "$SEMILLA" \
        > "$RES/simulador_$E.txt" 2>&1

    wait "$PID_MOTOR"

    RUN=$(sed -n 's/.*Identificador de ejecución: *\([0-9]\{1,\}\).*/\1/p' \
          "$RES/simulador_$E.txt" | head -1)
    echo "$E $RUN" | tee -a "$RES/run_ids.txt"

    # Se evalúa inmediatamente, cuando el topic todavía es pequeño.
    python -m tests.evaluar_deteccion --run "$RUN" \
        --salida "$RES/deteccion_$E.md" > "$RES/deteccion_$E.txt" 2>&1

    tail -4 "$RES/motor_$E.txt"
done

# --------------------------------------------------------------------------
# Fase 6: sumidero e informes
# --------------------------------------------------------------------------
log "Fase 6 - Persistencia de alertas y generación de informes"
python -m src.sink.alert_sink --desde-inicio --umbral 80 --inactividad 20 \
    > "$RES/sumidero.txt" 2>&1
tail -4 "$RES/sumidero.txt"

RUN_500=$(awk '$1=="500eps"{print $2}' "$RES/run_ids.txt")
python -m src.sink.alert_sink --informe --run "$RUN_500" \
    > "$RES/informe_alertas_500eps.md" 2>&1
python -m src.sink.alert_sink --informe \
    > "$RES/informe_alertas_global.md" 2>&1

# --------------------------------------------------------------------------
# Fase 7: reparto entre particiones y muestras de los esquemas
# --------------------------------------------------------------------------
log "Fase 7 - Reparto entre particiones"
koff --topic eventos | tee "$RES/particiones_eventos.txt"
koff --topic alertas | tee "$RES/compactacion.txt"
koff --topic iocs    | tee -a "$RES/compactacion.txt"

log "Fase 7b - Muestras de los esquemas (verificación de los campos nuevos)"
( cd docker && docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic iocs --from-beginning --max-messages 1 --property print.key=true ) \
  > "$RES/muestra_ioc.json" 2>/dev/null || true

( cd docker && docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic alertas --from-beginning --max-messages 1 ) \
  > "$RES/muestra_alerta.json" 2>/dev/null || true

log "Campaña completada. Resultados en $RES/"
echo
echo "Comprueba a mano que muestra_alerta.json contiene los campos nuevos:"
echo "  amenazas, primera_vez, reporters   (dentro del bloque \"ioc\")"