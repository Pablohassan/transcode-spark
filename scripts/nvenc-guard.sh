#!/bin/bash
# =============================================================================
# nvenc-guard.sh — plafond dur du nombre d'encodages NVENC simultanes.
# S'installe en /usr/local/bin/ffmpeg sur le Spark A (.31). Le PATH non
# interactif est /usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin, donc ce
# script masque /usr/bin/ffmpeg sans que le client change sa commande.
#
# POURQUOI (incident du 2026-09-21)
# ---------------------------------
# Les deux vLLM co-resident detiennent 80 336 MiB des 121 GiB de memoire
# UNIFIEE du GB10. Quatre pipes SSH concurrents (sessions damso 45/51/53/56)
# ont fait tomber MemAvailable de 28,4 GiB a 2,3 GiB, puis 724 lignes noyau
# "NVRM: Out of memory" en 5 min, puis reset a froid de la machine. Cinq
# redemarrages dans la journee. Rien ne limitait le nombre d'encodages: la
# voie SSH ignore le MAX_CONCURRENT_JOBS de l'API, et le cgroup de damso
# (MemoryMax=6 GiB) ne compte pas les allocations CUDA/NVENC sur GB10.
#
# LE MECANISME: flock + descripteur legue a exec
# ----------------------------------------------
# N fichiers-slots dans /run/lock/nvenc/. On en verrouille un, puis on exec
# ffmpeg EN LUI LEGUANT le descripteur. C'est le NOYAU qui relache le verrou
# a la mort du processus — fin normale, SIGKILL, OOM-kill, session SSH coupee.
# Aucun slot ne peut fuiter, donc il n'y a jamais de compteur a reparer.
#
# POURQUOI ATTENDRE PUIS REFUSER, ET NON LANCER QUAND MEME
# -------------------------------------------------------
# Avec `cat film.mkv | ssh spark 'ffmpeg -i pipe:0 ...'`, stdin est un pipe non
# rembobinable. On refuse AVANT d'avoir lu le moindre octet: le client peut
# relancer sans perte. Lancer quand meme sous charge soutenue — c'est ce que
# faisait la version precedente — degenere exactement en la saturation qu'on
# veut empecher.
#
# INVARIANTS — leur violation corrompt le flux client SANS ERREUR VISIBLE
# ----------------------------------------------------------------------
#   1. on ne touche JAMAIS stdin        -> sonde en -nostdin ET </dev/null
#   2. on n'ecrit JAMAIS sur stdout     -> stdout EST le flux video
#   3. exec final, jamais un sous-shell -> preserve les fd et le code de sortie
#   4. infrastructure absente -> on s'efface (jamais pire que notre absence)
# Preuves executables: scripts/test-nvenc-guard.sh
# =============================================================================
set -uo pipefail

REAL_FFMPEG="${NVENC_GUARD_REAL:-/usr/bin/ffmpeg}"
SLOT_DIR="${NVENC_GUARD_SLOT_DIR:-/run/lock/nvenc}"
# 4 et non 2 (2026-09-22): un encodage mesure 467-566 MiB sur cette machine
# (38 releves sur la charge reelle de damso, plus quatre temoins en 1080p, 4K,
# pipe et scale_cuda). La valeur 2 avait ete posee en urgence sur un releve de
# 36 471 MiB qui n'a jamais pu etre reproduit. Le plafond reste la pour borner
# la queue, pas pour brider le fonctionnement normal.
# 2 (2026-12-02, retour de RMA, decision de l'utilisateur) : la Spark A porte
# maintenant le 27B ET Inkling (90,7 GiB aux vLLM contre 80,3 en septembre,
# ~16 GiB disponibles au lieu de 28,4). Plafond NVENC TOTAL = 3 : 2 ici (voie
# SSH) + MAX_CONCURRENT_JOBS=1 cote API (docker-compose.override.yml pose par
# infra-homelab/ansible/spark-a-transcode.yml). Les fichiers-slots sont crees
# en 0666 par /etc/tmpfiles.d/nvenc-guard.conf (meme playbook) : ce nombre et
# celui des fichiers doivent rester egaux.
# 1 (2026-12-04, decision de l'utilisateur : « un vrai plafond a un encodage ») :
# plafond NVENC GLOBAL, toutes voies confondues. Le conteneur de l'API lance
# desormais son ffmpeg a travers CE garde (meme /run/lock/nvenc monte depuis
# l'hote, NVENC_GUARD_TIMEOUT=0 de son cote) : un seul verrou noyau pour l'API et
# le pipe SSH. Motif : la machine qui transcode porte aussi des services critiques,
# un gel n'y est pas acceptable. Une seule ligne slot.1 dans /etc/tmpfiles.d/nvenc-guard.conf.
SLOTS="${NVENC_GUARD_SLOTS:-1}"
TIMEOUT="${NVENC_GUARD_TIMEOUT:-1800}"
INTERVAL="${NVENC_GUARD_INTERVAL:-5}"
PROBE_SIZE="${NVENC_GUARD_PROBE_SIZE:-256x256}"

log() { logger -t nvenc-guard -p user.notice -- "$*" 2>/dev/null || true; }

# --- Invariant 4: fail-open ---------------------------------------------------
# /run/lock est un tmpfs: le repertoire disparait a chaque reboot. S'il manque
# (regle tmpfiles absente, montage change), on s'efface plutot que de casser
# ffmpeg pour tout le monde sur la machine.
[[ -x "$REAL_FFMPEG" ]] || { echo "nvenc-guard: $REAL_FFMPEG introuvable" >&2; exit 127; }
[[ -d "$SLOT_DIR" ]] || exec "$REAL_FFMPEG" "$@"

# --- Chemin rapide ------------------------------------------------------------
# Un remux, une extraction de piste, un `ffmpeg -encoders` ne touchent pas le
# GPU et ne doivent rien payer.
uses_gpu=0
for arg in "$@"; do
  case "$arg" in
    *nvenc* | *cuvid* | *cuda* | *npp*) uses_gpu=1; break ;;
  esac
done
((uses_gpu)) || exec "$REAL_FFMPEG" "$@"

# --- Sonde --------------------------------------------------------------------
# Cree puis detruit un contexte CUDA + une session NVENC reels. Un seuil
# statique sur MemAvailable ne discrimine pas (echecs mesures a 14,8 GiB
# disponibles, succes a 8,96 GiB selon la charge): seule une allocation reelle
# dit la verite. `-nostdin` ET `</dev/null` sont tous deux necessaires.
probe() {
  "$REAL_FFMPEG" -hide_banner -loglevel error -nostdin \
    -f lavfi -i "testsrc=size=${PROBE_SIZE}:rate=1" -frames:v 1 \
    -c:v h264_nvenc -f null - </dev/null >/dev/null 2>&1
}

# --- Acquisition --------------------------------------------------------------
# fd 9 en dur, et non `{fd}` : un descripteur alloue par `exec 9<>` survit a
# coup sur a l'exec, la forme {var} a un comportement close-on-exec qui varie
# selon la version de bash. Ici cela deciderait silencieusement si le verrou
# tient ou non pendant l'encodage.
waited=0
while :; do
  for i in $(seq 1 "$SLOTS"); do
    exec 9<>"${SLOT_DIR}/slot.${i}" 2>/dev/null || continue
    if flock -n 9; then
      ((waited)) && log "slot ${i} obtenu apres ${SECONDS}s (uid=$(id -u))"
      exec "$REAL_FFMPEG" "$@"
    fi
    exec 9>&-
  done

  if ((SECONDS >= TIMEOUT)); then
    log "refus: ${SLOTS} slots occupes depuis ${SECONDS}s (uid=$(id -u))"
    echo "nvenc-guard: GPU sature, les ${SLOTS} emplacements NVENC sont pris depuis ${SECONDS}s." >&2
    echo "nvenc-guard: encodage REFUSE. Aucun octet n'a ete lu sur stdin, relance sans perte." >&2
    echo "nvenc-guard: ATTENTION, ton shell a quand meme cree le fichier de sortie, il est VIDE." >&2
    exit 75
  fi

  if ! ((waited)); then
    # SYSLOG UNIQUEMENT — surtout pas stderr. Le client peut parser stderr via
    # `-progress pipe:2` (c'est le cas de la commande de damso), et une ligne
    # parasite au milieu du flux de progression casse son analyseur. Le message
    # de REFUS ci-dessus, lui, peut aller sur stderr: a ce moment-la ffmpeg ne
    # sera jamais lance, donc il n'y a aucun flux de progression a corrompre.
    # Regression introduite le 2026-09-22 et constatee en production le jour
    # meme: l'avertissement etait deja ecrit dans la version precedente.
    log "les ${SLOTS} slots sont pris, attente (uid=$(id -u))"
    waited=1
  fi
  sleep "$INTERVAL"
done
