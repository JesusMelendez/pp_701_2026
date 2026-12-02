#!/usr/bin/env bash
# Copia los microdatos locales, comprueba Docker y levanta MinIO, Hive y el pipeline.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

es_windows() {
    case "$(uname -s 2>/dev/null || echo unknown)" in
        MINGW*|MSYS*|CYGWIN*) return 0 ;;
        *) return 1 ;;
    esac
}

a_unix() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -u "$1"
    else
        printf '%s\n' "$1"
    fi
}

docker_listo() {
    docker info >/dev/null 2>&1
}

esperar_motor() {
    local limite=$((SECONDS + 180))
    while (( SECONDS < limite )); do
        if docker_listo; then
            return 0
        fi
        sleep 5
    done
    return 1
}

buscar_desktop() {
    local candidatos=() ruta base
    if [[ -n "${PROGRAMFILES:-}" ]]; then
        candidatos+=("$(a_unix "$PROGRAMFILES")/Docker/Docker/Docker Desktop.exe")
    fi
    if [[ -n "${LOCALAPPDATA:-}" ]]; then
        base="$(a_unix "$LOCALAPPDATA")"
        candidatos+=(
            "$base/Docker/Docker Desktop.exe"
            "$base/Programs/Docker/Docker/Docker Desktop.exe"
        )
    fi
    candidatos+=(
        "/c/Program Files/Docker/Docker/Docker Desktop.exe"
        "/c/Program Files (x86)/Docker/Docker/Docker Desktop.exe"
    )
    for ruta in "${candidatos[@]}"; do
        if [[ -f "$ruta" ]]; then
            printf '%s\n' "$ruta"
            return 0
        fi
    done
    return 1
}

abrir_desktop() {
    local win
    win="$(cygpath -w "$1")"
    MSYS_NO_PATHCONV=1 cmd.exe /c start "" "$win" >/dev/null 2>&1 || true
}

asegurar_docker() {
    local desktop

    if command -v docker >/dev/null 2>&1; then
        if docker_listo; then
            echo "Docker ya esta instalado y el motor responde."
            docker version
            return 0
        fi
        if ! es_windows; then
            echo "Docker esta instalado, pero el motor no responde." >&2
            exit 1
        fi
        if ! desktop="$(buscar_desktop)"; then
            echo "docker existe, pero no encontre Docker Desktop para arrancarlo." >&2
            exit 1
        fi
        echo "Docker esta instalado. Abriendo Docker Desktop y esperando al motor..."
        abrir_desktop "$desktop"
        if esperar_motor; then
            echo "El motor de Docker ya responde."
            docker version
            return 0
        fi
        echo "Docker Desktop no quedo listo en 3 minutos. Abrelo a mano y vuelve a ejecutar este script." >&2
        exit 1
    fi

    if ! es_windows; then
        echo "No esta docker. Instala Docker y vuelve a ejecutar este script." >&2
        exit 1
    fi
    if ! command -v winget >/dev/null 2>&1; then
        echo "No esta winget. Instala Docker Desktop desde https://docs.docker.com/desktop/setup/install/windows-install/" >&2
        exit 1
    fi

    echo "Instalando Docker Desktop..."
    echo "Si Windows pide administrador, acepta el aviso."
    MSYS_NO_PATHCONV=1 winget install -e --id Docker.DockerDesktop --accept-package-agreements --accept-source-agreements
    if desktop="$(buscar_desktop)"; then
        echo "Instalacion terminada. Abriendo Docker Desktop..."
        echo "La primera vez Docker Desktop puede pedir reiniciar Windows y aceptar la licencia."
        abrir_desktop "$desktop"
    else
        echo "Instalacion terminada. Abre Docker Desktop desde el menu Inicio y acepta la licencia."
    fi
}

copiar_si_falta() {
    local nombre="$1" origen="$2" destino="$ROOT/datos/$nombre"
    if [[ -f "$destino" ]]; then
        return 0
    fi
    if [[ ! -f "$origen" ]]; then
        echo "Falta $origen. Descarga el CSV de INEGI o copialo a $destino" >&2
        exit 1
    fi
    cp -f -- "$origen" "$destino"
    echo "Copiado $nombre"
}

asegurar_docker

mkdir -p "$ROOT/datos"
if [[ -n "${USERPROFILE:-}" ]] && command -v cygpath >/dev/null 2>&1; then
    downloads="$(a_unix "$USERPROFILE")/Downloads"
else
    downloads="$HOME/Downloads"
fi

copiar_si_falta "enasic_2022.zip" "$downloads/enasic_2022_bd_csv.zip"
copiar_si_falta "enut_2024.zip" "$downloads/enut_2024_bd_csv.zip"

docker compose up -d --build

echo ""
echo "MinIO:  http://localhost:9001  (admin / password123)"
echo "Sigue el pipeline con: docker compose logs -f observatorio"
