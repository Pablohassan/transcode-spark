#!/bin/bash
# =============================================================================
# nvenc-watchdog.sh — tue un ffmpeg dont les allocations GPU s'emballent, et
# enregistre en continu la memoire GPU par processus.
#
# POURQUOI (incidents des 2026-09-21 au 2026-09-24)
# -------------------------------------------------
# Le Spark A se fige et se reinitialise a froid. Mesures:
#   - la memoire part dans la zone que /proc/meminfo n'attribue a aucun pool:
#     pendant l'effondrement du 23/09 23:16-23:18, AnonPages reste plat
#     (7,4 -> 8,0 -> 6,0 GiB) et Slab ne prend que ~1,6 GiB, alors que ~66 GiB
#     disparaissent. Sur GB10 (memoire unifiee) c'est la zone du pilote NVIDIA.
#   - c'est une falaise, pas une fuite: 59 GiB stables pendant 5 min, puis
#     -25 GiB en une minute, -33,5 la suivante, mort. Soit ~30 GiB/min.
#   - aucune erreur Xid (DCGM_FI_DEV_XID_ERRORS reste a 0): pas de panne GPU.
#   - un ffmpeg a ete pris une fois a 36 471 MiB alors que le cout normal,
#     mesure des dizaines de fois sur la charge reelle et sur quatre temoins
#     (1080p, 4K, pipe, scale_cuda), est de 465 a 566 MiB.
# Un plafond de CONCURRENCE ne protege pas: un seul emballement suffit. D'ou un
# veilleur qui vise la taille, pas le nombre.
#
# POURQUOI SEULEMENT ffmpeg
# -------------------------
# vLLM detient legitimement 48-51 GiB. Un seuil applique a tous le tuerait
# immediatement et couperait la passerelle LLM (Politika en depend). Le veilleur
# identifie sa cible par /proc/<pid>/exe, et non par le nom que rend nvidia-smi
# (qui peut etre tronque). Si un NON-ffmpeg franchit le seuil d'alerte, on
# JOURNALISE sans tuer: cette decision-la revient a un humain.
#
# LES DEUX REGLES
# ---------------
#   R1  un ffmpeg au-dessus de KILL_MIB               -> tue
#   R2  memoire disponible sous FLOOR_MIB             -> tue le plus gros ffmpeg
# R2 rattrape le cas ou l'emballement se repartit sous le seuil de R1.
#
# COUT POUR LE CLIENT — a dire a l'utilisateur du pipe SSH
# --------------------------------------------------------
# Un transcode tue rend un fichier TRONQUE, pas un fichier absent: le shell du
# client a deja ouvert sa redirection. Le code de sortie est non nul, et c'est
# la seule chose fiable a tester. Chaque mise a mort est journalisee avec le
# releve complet qui l'a motivee, pour qu'on sache quoi lui dire.
# =============================================================================
set -uo pipefail

INTERVAL="${NVENC_WATCHDOG_INTERVAL:-10}"
KILL_MIB="${NVENC_WATCHDOG_KILL_MIB:-6144}"
ALERT_MIB="${NVENC_WATCHDOG_ALERT_MIB:-61440}"
FLOOR_MIB="${NVENC_WATCHDOG_FLOOR_MIB:-6144}"
TRACE="${NVENC_WATCHDOG_TRACE:-/var/log/nvenc-watchdog.tsv}"
TRACE_MAX_LINES="${NVENC_WATCHDOG_TRACE_MAX_LINES:-400000}"

log() { logger -t nvenc-watchdog -p user.notice -- "$*" 2>/dev/null || true; }
alerte() { logger -t nvenc-watchdog -p user.warning -- "$*" 2>/dev/null || true; }

mem_available_mib() {
  local kib
  kib=$(sed -n 's/^MemAvailable:[[:space:]]*\([0-9]*\) kB$/\1/p' /proc/meminfo 2>/dev/null)
  [[ -n "$kib" ]] && echo $((kib / 1024)) || echo 999999
}

# Identification fiable de la cible: le binaire pointe par /proc/<pid>/exe.
est_ffmpeg() {
  local exe
  exe=$(readlink -f "/proc/$1/exe" 2>/dev/null) || return 1
  [[ "${exe##*/}" == "ffmpeg" ]]
}

# Tout ce qu'on veut savoir APRES coup, capture AVANT de tuer.
preuves() {
  local pid="$1" raison="$2"
  local cmd user
  cmd=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | head -c 400)
  user=$(stat -c '%U' "/proc/$pid" 2>/dev/null)
  alerte "MISE A MORT pid=$pid user=${user:-?} raison=$raison"
  alerte "  cmd: ${cmd:-inconnue}"
  alerte "  mem: $(free -m | sed -n '2p')"
  while IFS= read -r l; do alerte "  gpu: $l"; done < <(
    timeout 10 nvidia-smi --query-compute-apps=pid,process_name,used_memory \
      --format=csv,noheader 2>/dev/null)
}

tuer() {
  local pid="$1" raison="$2"
  preuves "$pid" "$raison"
  kill -TERM "$pid" 2>/dev/null
  for _ in 1 2 3 4 5; do
    sleep 1
    kill -0 "$pid" 2>/dev/null || { alerte "  pid=$pid termine sur SIGTERM"; return; }
  done
  kill -KILL "$pid" 2>/dev/null
  alerte "  pid=$pid n'a pas cede: SIGKILL"
}

log "demarrage: intervalle=${INTERVAL}s kill_ffmpeg>=${KILL_MIB}MiB plancher=${FLOOR_MIB}MiB alerte_autre>=${ALERT_MIB}MiB"
touch "$TRACE" 2>/dev/null

# Colonnes de la trace — une ligne SYS par cycle, puis une ligne PROC par client
# CUDA. La ligne SYS existe meme quand aucun client ne tourne: sans elle on ne
# distingue pas "rien n'allouait" de "le veilleur ne tournait pas", et c'est
# exactement la distinction qui manquait pendant les incidents.
#   SYS   horodatage  SYS   -        -       mem_disponible_MiB
#   PROC  horodatage  pid   user     nom     mem_MiB            mem_disponible_MiB
tours=0
while :; do
  horodatage=$(date --iso-8601=seconds)
  dispo=$(mem_available_mib)
  releve=$(timeout 10 nvidia-smi --query-compute-apps=pid,process_name,used_memory \
    --format=csv,noheader 2>/dev/null)

  gros_pid=0
  gros_mem=0

  printf '%s\tSYS\t-\t-\t-\t%s\n' "$horodatage" "$dispo" >> "$TRACE"

  if [[ -n "$releve" ]]; then
    while IFS=',' read -r pid nom mem; do
      pid="${pid//[[:space:]]/}"
      mem="${mem//[^0-9]/}"
      nom="${nom#"${nom%%[![:space:]]*}"}"
      [[ "$pid" =~ ^[0-9]+$ && "$mem" =~ ^[0-9]+$ ]] || continue

      # Le proprietaire repond directement a "est-ce un job de damso ?".
      proprio=$(stat -c '%U' "/proc/$pid" 2>/dev/null)
      printf '%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$horodatage" "$pid" "${proprio:-?}" "$nom" "$mem" "$dispo" >> "$TRACE"

      if est_ffmpeg "$pid"; then
        ((mem > gros_mem)) && { gros_mem=$mem; gros_pid=$pid; }
        if ((mem >= KILL_MIB)); then
          tuer "$pid" "R1 ffmpeg a ${mem}MiB >= ${KILL_MIB}MiB"
        fi
      elif ((mem >= ALERT_MIB)); then
        # Jamais de mise a mort automatique hors ffmpeg: couper vLLM casserait
        # la passerelle LLM. On signale, un humain tranche.
        alerte "NON-ffmpeg volumineux (non tue) pid=$pid nom=$nom mem=${mem}MiB"
      fi
    done <<< "$releve"
  fi

  # R2 — filet: la machine etouffe et aucun ffmpeg n'a franchi R1 seul.
  if ((dispo < FLOOR_MIB)) && ((gros_pid > 0)); then
    tuer "$gros_pid" "R2 memoire disponible ${dispo}MiB < ${FLOOR_MIB}MiB, plus gros ffmpeg a ${gros_mem}MiB"
  fi

  # Rotation simple: la trace ne doit jamais remplir la racine.
  if ((++tours % 360 == 0)); then
    lignes=$(wc -l < "$TRACE" 2>/dev/null || echo 0)
    if ((lignes > TRACE_MAX_LINES)); then
      tail -n $((TRACE_MAX_LINES / 2)) "$TRACE" > "${TRACE}.tmp" 2>/dev/null &&
        mv "${TRACE}.tmp" "$TRACE" &&
        log "trace ramenee de ${lignes} a $((TRACE_MAX_LINES / 2)) lignes"
    fi
  fi

  sleep "$INTERVAL"
done
