#!/usr/bin/env bash
# =============================================================================
# Tests d'acceptation du garde-fou NVENC (scripts/nvenc-guard.sh).
#
# A executer SUR le Spark A, par l'operateur, apres toute installation ou
# modification du garde-fou. Le garde-fou s'intercale devant /usr/bin/ffmpeg et
# plafonne le nombre d'encodages NVENC simultanes par des emplacements flock
# (version du 2026-09-22 ; la precedente sondait le GPU puis lancait quand meme).
#
# Les tests tournent dans un dossier d'emplacements TEMPORAIRE
# (NVENC_GUARD_SLOT_DIR) : ils ne prennent jamais les emplacements de production
# de /run/lock/nvenc, et ne bloquent donc pas un encodage de Damso en cours.
#
# Ces tests existent pour prouver les trois invariants dont depend la
# CORRECTION du transfert, pas seulement le confort:
#   1. le garde-fou ne consomme JAMAIS stdin (c'est la video du client)
#   2. il n'ecrit JAMAIS sur stdout (stdout EST le flux video)
#   3. il propage le code de sortie du vrai ffmpeg
# Une violation de 1 ou 2 produit un fichier tronque ou corrompu SILENCIEUSEMENT.
#
# Usage:  GUARD=/chemin/vers/le/garde-fou ./test-nvenc-guard.sh
# =============================================================================
set -uo pipefail

GUARD="${GUARD:-/usr/local/bin/ffmpeg}"
REAL="${REAL:-/usr/bin/ffmpeg}"

TMP=$(mktemp -d)
DETENTEURS=()
trap 'kill "${DETENTEURS[@]}" 2>/dev/null; rm -rf "$TMP"' EXIT

# Emplacements isoles, 1 comme en production depuis le 04/12/2026 (plafond NVENC
# global : la voie API passe derriere le meme verrou que la voie SSH).
export NVENC_GUARD_SLOT_DIR="$TMP/slots"
export NVENC_GUARD_SLOTS=1
mkdir -p "$NVENC_GUARD_SLOT_DIR"
touch "$NVENC_GUARD_SLOT_DIR/slot.1"

# Occupe un emplacement depuis un autre processus, comme le ferait un encodage
# en cours. Renvoie le pid du detenteur dans la variable DETENTEUR.
#
# -o (--close) INDISPENSABLE : sans lui, flock legue le descripteur verrouille a
# son enfant `sleep`, et tuer le pid de flock laisse le sleep orphelin tenir le
# verrou (vu le 2026-12-02 : T6 jamais libere, puis T5 bloque 30 s derriere).
occuper() {
  flock -o "$NVENC_GUARD_SLOT_DIR/slot.$1" sleep 60 &
  DETENTEUR=$!
  DETENTEURS+=("$DETENTEUR")
  sleep 0.3
}

pass=0
fail=0
ok() { echo "  PASS  $1"; pass=$((pass + 1)); }
ko() { echo "  FAIL  $1"; echo "        $2"; fail=$((fail + 1)); }

echo "garde-fou teste : $GUARD"
echo "binaire reel    : $REAL"
echo

if [[ ! -x "$GUARD" ]]; then
  echo "  FAIL  le garde-fou est absent ou non executable"
  echo
  echo "resultat : 0 pass, 1 fail"
  exit 1
fi

# Fixture: une petite video reelle a pousser dans stdin.
"$REAL" -hide_banner -loglevel error -y \
  -f lavfi -i testsrc=size=320x240:rate=25:duration=2 \
  -c:v mpeg4 -f matroska "$TMP/in.mkv" </dev/null 2>/dev/null

# Sortie en H.264 brut (pas de conteneur): le muxer matroska ecrit un SegmentUID
# aleatoire, ce qui rendrait toute comparaison octet a octet impossible.
NVENC_ARGS=(-hide_banner -nostdin -loglevel error
  -i pipe:0 -map 0:v:0 -c:v h264_nvenc -preset p5 -cq 23 -f h264 pipe:1)

# --- T1 -----------------------------------------------------------------
# Une commande sans option GPU ne doit pas payer le cout de la sonde.
echo "T1  chemin rapide sans option GPU : pas de sonde, exit 0"
t0=$SECONDS
"$GUARD" -hide_banner -encoders >"$TMP/encoders.txt" 2>/dev/null </dev/null
rc=$?
elapsed=$((SECONDS - t0))
if [[ $rc -eq 0 ]] && grep -q h264_nvenc "$TMP/encoders.txt" && ((elapsed < 2)); then
  ok "exit=0, encodeurs listes, ${elapsed}s"
else
  ko "le chemin rapide ne se comporte pas comme le binaire reel" \
    "rc=$rc elapsed=${elapsed}s lignes=$(wc -l <"$TMP/encoders.txt")"
fi

# --- T2 -----------------------------------------------------------------
# LE test central: meme entree sur stdin, sortie octet pour octet identique.
# Prouve d'un coup l'invariant stdin (rien n'a ete mange) et l'invariant
# stdout (rien n'a ete injecte).
echo "T2  sortie octet pour octet identique au binaire reel"
"$REAL" "${NVENC_ARGS[@]}" <"$TMP/in.mkv" >"$TMP/ref.h264" 2>/dev/null
"$GUARD" "${NVENC_ARGS[@]}" <"$TMP/in.mkv" >"$TMP/got.h264" 2>/dev/null
rc=$?
ref_size=$(stat -c%s "$TMP/ref.h264" 2>/dev/null || echo 0)
got_size=$(stat -c%s "$TMP/got.h264" 2>/dev/null || echo 0)
if [[ $rc -eq 0 ]] && ((ref_size > 0)) && cmp -s "$TMP/ref.h264" "$TMP/got.h264"; then
  ok "${got_size} octets, identiques"
else
  ko "la sortie differe du binaire reel" "rc=$rc reference=${ref_size}o obtenu=${got_size}o"
fi

# --- T3 -----------------------------------------------------------------
echo "T3  code de sortie propage a l'identique"
"$REAL" -hide_banner -loglevel error -i "$TMP/absent.mkv" \
  -c:v h264_nvenc -f null - </dev/null >/dev/null 2>&1
rc_real=$?
"$GUARD" -hide_banner -loglevel error -i "$TMP/absent.mkv" \
  -c:v h264_nvenc -f null - </dev/null >/dev/null 2>&1
rc_guard=$?
if [[ $rc_guard -eq $rc_real ]] && [[ $rc_real -ne 0 ]]; then
  ok "rc=$rc_guard des deux cotes"
else
  ko "code de sortie non propage" "garde-fou=$rc_guard reel=$rc_real"
fi

# --- T4 -----------------------------------------------------------------
# Comportement du 2026-09-22 : tous les emplacements pris -> attente bornee,
# puis REFUS (exit 75) SANS avoir lu un octet de stdin ni ecrit sur stdout.
# C'est ce qui permet au client de relancer sans perte. On le prouve en
# faisant suivre le garde-fou d'un `cat` sur le MEME stdin : il doit recuperer
# le fichier entier. (L'ancien T4 testait « sonde en echec puis lancement
# quand meme », comportement retire parce qu'il menait a la saturation.)
echo "T4  emplacements tous pris : attente bornee, refus 75, stdin intact, stdout vide"
occuper 1; d1=$DETENTEUR
t0=$SECONDS
{
  NVENC_GUARD_TIMEOUT=3 NVENC_GUARD_INTERVAL=1 \
    "$GUARD" "${NVENC_ARGS[@]}" >"$TMP/refuse.h264" 2>/dev/null
  echo $? >"$TMP/rc4"
  cat >"$TMP/reste.mkv"
} <"$TMP/in.mkv"
rc=$(cat "$TMP/rc4")
elapsed=$((SECONDS - t0))
if [[ $rc -eq 75 ]] && ((elapsed >= 3)) && [[ ! -s "$TMP/refuse.h264" ]] &&
  cmp -s "$TMP/in.mkv" "$TMP/reste.mkv"; then
  ok "refus 75 apres ${elapsed}s, 0 octet ecrit, stdin rendu intact au client"
else
  ko "le refus ne respecte pas les invariants" \
    "rc=$rc elapsed=${elapsed}s stdout=$(stat -c%s "$TMP/refuse.h264")o reste=$(stat -c%s "$TMP/reste.mkv")o/$(stat -c%s "$TMP/in.mkv")o"
fi

# --- T6 -----------------------------------------------------------------
# Un emplacement se libere a la MORT de son detenteur (c'est le noyau qui
# relache le verrou) : un garde-fou en attente doit alors partir et produire
# la sortie exacte. Prouve qu'aucun emplacement ne peut fuiter.
echo "T6  un detenteur meurt : le garde-fou en attente obtient l'emplacement"
t0=$SECONDS
( sleep 2; kill "$d1" 2>/dev/null ) &
NVENC_GUARD_TIMEOUT=20 NVENC_GUARD_INTERVAL=1 \
  "$GUARD" "${NVENC_ARGS[@]}" <"$TMP/in.mkv" >"$TMP/libere.h264" 2>/dev/null
rc=$?
elapsed=$((SECONDS - t0))
if [[ $rc -eq 0 ]] && ((elapsed >= 2)) && cmp -s "$TMP/ref.h264" "$TMP/libere.h264"; then
  ok "parti apres ${elapsed}s, sortie identique au binaire reel"
else
  ko "l'emplacement libere n'a pas ete repris" \
    "rc=$rc elapsed=${elapsed}s taille=$(stat -c%s "$TMP/libere.h264" 2>/dev/null || echo 0)o"
fi

# --- T7 -----------------------------------------------------------------
# TIMEOUT=0 est le reglage du conteneur de l'API (04/12/2026) : GPU pris ->
# refus 75 IMMEDIAT, pour que le job revienne dans la file de l'application au
# lieu de rester « running » a 0 % pendant l'attente. Memes invariants que T4.
echo "T7  TIMEOUT=0, emplacement pris : refus 75 immediat, stdin intact, stdout vide"
occuper 1; d7=$DETENTEUR
t0=$SECONDS
{
  NVENC_GUARD_TIMEOUT=0 "$GUARD" "${NVENC_ARGS[@]}" >"$TMP/refuse7.h264" 2>/dev/null
  echo $? >"$TMP/rc7"
  cat >"$TMP/reste7.mkv"
} <"$TMP/in.mkv"
rc=$(cat "$TMP/rc7")
elapsed=$((SECONDS - t0))
kill "$d7" 2>/dev/null
if [[ $rc -eq 75 ]] && ((elapsed < 2)) && [[ ! -s "$TMP/refuse7.h264" ]] &&
  cmp -s "$TMP/in.mkv" "$TMP/reste7.mkv"; then
  ok "refus 75 en ${elapsed}s, 0 octet ecrit, stdin rendu intact"
else
  ko "le refus immediat ne respecte pas les invariants" \
    "rc=$rc elapsed=${elapsed}s stdout=$(stat -c%s "$TMP/refuse7.h264")o"
fi

# --- T5 -----------------------------------------------------------------
# Le garde-fou est installe en /usr/local/bin/ffmpeg, qui precede /usr/bin
# dans le PATH. S'il invoquait "ffmpeg" par son nom il s'appellerait lui-meme.
echo "T5  aucune recursion quand le garde-fou s'appelle ffmpeg et precede /usr/bin"
mkdir -p "$TMP/bin"
cp "$GUARD" "$TMP/bin/ffmpeg"
chmod +x "$TMP/bin/ffmpeg"
t0=$SECONDS
PATH="$TMP/bin:$PATH" timeout 30 "$TMP/bin/ffmpeg" -hide_banner -loglevel error \
  -f lavfi -i testsrc=size=256x256:rate=1 -frames:v 1 \
  -c:v h264_nvenc -f null - </dev/null >/dev/null 2>&1
rc=$?
elapsed=$((SECONDS - t0))
if [[ $rc -eq 0 ]] && ((elapsed < 25)); then
  ok "termine en ${elapsed}s, exit=0"
else
  ko "recursion probable ou echec" "rc=$rc elapsed=${elapsed}s (124 = timeout)"
fi

echo
echo "resultat : $pass pass, $fail fail"
[[ $fail -eq 0 ]]
