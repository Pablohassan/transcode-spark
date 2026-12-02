#!/usr/bin/env bash
# =============================================================================
# Tests d'acceptation du garde-fou NVENC (scripts/nvenc-guard.sh).
#
# A executer SUR le Spark A. Le garde-fou s'intercale devant /usr/bin/ffmpeg
# pour attendre que le GPU puisse accepter un contexte CUDA avant de demarrer.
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
trap 'rm -rf "$TMP"' EXIT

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
# On force la sonde a echouer avec une taille sous le minimum NVENC
# ("Frame Dimension less than the minimum supported value"). C'est un vrai
# echec de sonde, obtenu par un vrai reglage: aucun code de test en production.
# Le garde-fou doit alors attendre, puis lancer QUAND MEME au bout du delai,
# et la sortie doit rester intacte malgre les sondes repetees.
echo "T4  sonde en echec : attente bornee, puis execution, stdin intact"
t0=$SECONDS
NVENC_GUARD_PROBE_SIZE=64x64 NVENC_GUARD_TIMEOUT=3 NVENC_GUARD_INTERVAL=1 \
  "$GUARD" "${NVENC_ARGS[@]}" <"$TMP/in.mkv" >"$TMP/waited.h264" 2>/dev/null
rc=$?
elapsed=$((SECONDS - t0))
if [[ $rc -eq 0 ]] && cmp -s "$TMP/ref.h264" "$TMP/waited.h264" && ((elapsed >= 3)); then
  ok "a attendu ${elapsed}s puis a produit une sortie identique"
else
  ko "l'attente ou le repli ne fonctionne pas" \
    "rc=$rc elapsed=${elapsed}s taille=$(stat -c%s "$TMP/waited.h264" 2>/dev/null || echo 0)o"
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
