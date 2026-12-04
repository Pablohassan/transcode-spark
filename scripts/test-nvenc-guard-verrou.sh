#!/usr/bin/env bash
# =============================================================================
# Banc SANS GPU du verrou de nvenc-guard.sh (04/12/2026, plafond global a 1).
#
# Le banc complet (scripts/test-nvenc-guard.sh) exige NVENC et tourne sur la
# Spark. Celui-ci ne teste que la logique des emplacements, avec un FAUX ffmpeg
# (NVENC_GUARD_REAL) : il tourne n'importe ou il y a bash et flock (util-linux).
# macOS n'a pas flock : depuis la racine du depot,
#   docker run --rm -v "$PWD":/depot:ro debian:trixie-slim bash /depot/scripts/test-nvenc-guard-verrou.sh
# =============================================================================
set -uo pipefail

SOURCE="${GUARD:-$(cd "$(dirname "$0")" && pwd)/nvenc-guard.sh}"
TMP=$(mktemp -d)
DETENTEURS=()
trap 'kill "${DETENTEURS[@]}" 2>/dev/null; rm -rf "$TMP"' EXIT
# Le depot garde le script en 0644 ; le playbook le pose en 0755. On reproduit l'installation.
GUARD="$TMP/nvenc-guard"
install -m 0755 "$SOURCE" "$GUARD"

# Faux ffmpeg : recopie stdin sur stdout, rend 0. Suffit a voir si le garde l'a lance.
cat >"$TMP/faux-ffmpeg" <<'X'
#!/bin/bash
cat
X
chmod +x "$TMP/faux-ffmpeg"
export NVENC_GUARD_REAL="$TMP/faux-ffmpeg"
export NVENC_GUARD_SLOT_DIR="$TMP/slots"
export NVENC_GUARD_INTERVAL=1
mkdir -p "$NVENC_GUARD_SLOT_DIR"
# slot.2 existe exprès : un garde reste a 2 emplacements le prendrait.
touch "$NVENC_GUARD_SLOT_DIR/slot.1" "$NVENC_GUARD_SLOT_DIR/slot.2"
printf 'flux-video-du-client' >"$TMP/in"
GPU_ARGS=(-i pipe:0 -c:v h264_nvenc -f h264 pipe:1)

occuper() {
  flock -o "$NVENC_GUARD_SLOT_DIR/slot.$1" sleep 60 &
  DETENTEURS+=("$!")
  sleep 0.3
}

pass=0; fail=0
ok() { echo "  PASS  $1"; pass=$((pass + 1)); }
ko() { echo "  FAIL  $1"; echo "        $2"; fail=$((fail + 1)); }

echo "V1  emplacement libre : le vrai ffmpeg est lance, stdin transmis"
"$GUARD" "${GPU_ARGS[@]}" <"$TMP/in" >"$TMP/out1" 2>/dev/null; rc=$?
if [[ $rc -eq 0 ]] && cmp -s "$TMP/in" "$TMP/out1"; then ok "rc=0, flux transmis"; else ko "lancement" "rc=$rc"; fi

occuper 1
echo "V2  par DEFAUT (sans NVENC_GUARD_SLOTS), slot.1 tenu et slot.2 libre : refus 75"
{
  env -u NVENC_GUARD_SLOTS NVENC_GUARD_TIMEOUT=0 "$GUARD" "${GPU_ARGS[@]}" >"$TMP/out2" 2>/dev/null
  echo $? >"$TMP/rc2"
  cat >"$TMP/reste2"
} <"$TMP/in"
rc=$(cat "$TMP/rc2")
if [[ $rc -eq 75 ]] && [[ ! -s "$TMP/out2" ]] && cmp -s "$TMP/in" "$TMP/reste2"; then
  ok "refus 75, rien lu ni ecrit"
else
  ko "le defaut n'est pas un emplacement unique" "rc=$rc stdout=$(wc -c <"$TMP/out2")o"
fi

echo "V3  TIMEOUT=0, slot.1 tenu : refus immediat (< 2 s)"
t0=$SECONDS
NVENC_GUARD_SLOTS=1 NVENC_GUARD_TIMEOUT=0 "$GUARD" "${GPU_ARGS[@]}" <"$TMP/in" >"$TMP/out3" 2>/dev/null; rc=$?
el=$((SECONDS - t0))
if [[ $rc -eq 75 ]] && ((el < 2)); then ok "refus 75 en ${el}s"; else ko "refus non immediat" "rc=$rc ${el}s"; fi

echo "V4  sans option GPU, slot.1 tenu : chemin rapide, aucun verrou"
"$GUARD" -i pipe:0 -c:v copy pipe:1 <"$TMP/in" >"$TMP/out4" 2>/dev/null; rc=$?
if [[ $rc -eq 0 ]] && cmp -s "$TMP/in" "$TMP/out4"; then ok "rc=0 sans attendre"; else ko "chemin rapide" "rc=$rc"; fi

echo
echo "resultat : $pass pass, $fail fail"
[[ $fail -eq 0 ]]
