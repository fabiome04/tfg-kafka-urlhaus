#!/usr/bin/env bash
#
# Captura la configuración del entorno de pruebas (Tablas 6.1, 6.3 y 6.4 de la memoria).
# La versión de VirtualBox se obtiene en el anfitrión:  VBoxManage --version
#
# Uso: ./scripts/capturar_entorno.sh [fichero_de_salida]
#
set -u
cd "$(dirname "$0")/.."
SALIDA="${1:-docs/entorno.txt}"
mkdir -p "$(dirname "$SALIDA")"
{
    echo "# Entorno de pruebas - $(date -u '+%Y-%m-%d %H:%M:%S') UTC"
    echo; echo "## Sistema operativo y núcleo"
    lsb_release -a 2>/dev/null; uname -r
    echo; echo "## Procesador"
    lscpu | grep -E '^(Architecture|CPU\(s\)|Model name|Thread|Core|Socket|Hypervisor vendor|Virtualization type)'
    echo; echo "## Memoria e intercambio"
    free -h; swapon --show
    echo; echo "## Disco"
    df -h /
    echo; echo "## Docker"
    docker version --format 'Docker Engine {{.Server.Version}}' 2>/dev/null
    docker compose version 2>/dev/null
    ( cd docker && docker compose images 2>/dev/null )
    echo; echo "## Python y bibliotecas"
    python --version
    python -c 'import confluent_kafka as c; print("confluent-kafka", c.version()[0], "| librdkafka", c.libversion()[0])'
    pip freeze 2>/dev/null
} > "$SALIDA" 2>&1
echo "Entorno guardado en $SALIDA"
