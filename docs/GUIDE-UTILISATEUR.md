# Guide utilisateur — Service de transcodage vidéo

> Guide destiné à un nouvel utilisateur du service. Rédigé le 2026-08-10,
> validé par un test de bout en bout le même jour.

## Ce que fait le service

`https://transcode.agi-so.fr` est une API REST qui transcode des fichiers vidéo
sur GPU NVIDIA (NVENC). Vous envoyez un fichier (jusqu'à 24 GB), le serveur le
convertit (H.264, HEVC ou AV1), vous téléchargez le résultat. C'est
particulièrement rapide pour de la conversion en série (batch d'épisodes,
archives) : de l'ordre de 10 à 100× temps réel selon le contenu.

## Ce dont vous avez besoin

1. **Un identifiant** au format `utilisateur:motdepasse`, transmis par
   l'administrateur par un canal sûr (jamais par e-mail en clair, jamais dans
   un dépôt git). Stockez-le dans une variable d'environnement :

   ```bash
   export TRANSCODE_API_AUTH='votre_user:votre_motdepasse'
   ```

2. `curl` et `jq` (préinstallés sur macOS/Linux), ou n'importe quel langage
   capable de faire du HTTP multipart (exemple TypeScript complet dans
   `AGENTS.md` du dépôt).

## Vérifier que le service répond

```bash
# Sans authentification (healthcheck public)
curl -s https://transcode.agi-so.fr/waker/health
# → {"status":"ok","service":"transcode-waker","version":"0.2.0"}

# Avec authentification (liste des codecs disponibles)
curl -s --http1.1 -u "$TRANSCODE_API_AUTH" https://transcode.agi-so.fr/codecs | jq .
```

## Transcoder un fichier — les 4 étapes

```bash
# 1. Envoyer le fichier et créer le job
JOB_ID=$(curl -sS --http1.1 -u "$TRANSCODE_API_AUTH" -X POST \
    -F "file=@episode.mkv" \
    -F "target_codec=h264_nvenc" \
    -F "target_height=720" \
    -F "preset=p1" \
    -F "target_bitrate=2000k" \
    https://transcode.agi-so.fr/jobs | jq -r .id)

# 2. Suivre l'avancement (toutes les 2-5 s)
curl -sS --http1.1 -u "$TRANSCODE_API_AUTH" \
    https://transcode.agi-so.fr/jobs/$JOB_ID | jq '{status, percent: .progress.percent}'
# Attendre status = "done"

# 3. Télécharger le résultat
curl -sS --http1.1 -u "$TRANSCODE_API_AUTH" -o episode.mp4 \
    https://transcode.agi-so.fr/jobs/$JOB_ID/output

# 4. Nettoyer côté serveur (libère le disque, à faire systématiquement)
curl -sS --http1.1 -u "$TRANSCODE_API_AUTH" -X DELETE \
    https://transcode.agi-so.fr/jobs/$JOB_ID
```

**Plus simple** : le dépôt fournit un wrapper bash qui enchaîne ces 4 étapes
avec gestion d'erreurs et retry (`scripts/transcode-api-client.sh`) :

```bash
source transcode-api-client.sh
transcode_via_api episode.mkv episode.mp4 \
    --target_height=720 --preset=p1 --target_bitrate=2000k
```

## Choisir les paramètres

| Votre contenu | `target_height` | `target_bitrate` | Autres |
|---|---|---|---|
| Série TV SD (PAL 576p) | `480` | `1500k` | `preset=p1` |
| Série TV HD | `720` | `2500k` | `preset=p1` |
| Film 1080p | `1080` | `4000k` | `preset=p1` |
| Archive qualité maximale | `0` (pas de rescale) | *(omettre)* | `cq=20`, `preset=p5` |

Règles générales :

- `preset=p1` + `target_bitrate` = mode rapide (recommandé pour du batch,
  4-5× plus rapide que les réglages par défaut).
- `cq` sans bitrate = mode qualité (taille de fichier adaptative).
- `target_height=0` conserve la résolution d'origine.
- L'audio est géré automatiquement (`audio_mode=auto` : copie si AAC, sinon
  réencodage AAC 128k).

## Règles de bon usage

- **Toujours `--http1.1` avec curl** : HTTP/2 plafonne l'upload à ~55 Mbps par
  flux ; HTTP/1.1 est 3 à 5× plus rapide sur ce service.
- **Batch : 2 uploads en parallèle** (PARALLEL=2, jusqu'à 4 si fibre > 1 Gbps).
  Le serveur met en file d'attente au-delà de 3 jobs simultanés — c'est normal,
  vos fichiers s'uploadent pendant que les précédents transcodent.
- **Supprimez vos jobs** après téléchargement (étape 4) : le disque du serveur
  n'est pas infini, et les jobs sont purgés d'office après 60 min.
- **Limites** : 24 GB par fichier, 600 requêtes/min, timeout 2 h par job.

## Erreurs courantes et quoi faire

| Symptôme | Cause | Action |
|---|---|---|
| `401` | Identifiant incorrect | Vérifier `TRANSCODE_API_AUTH` (format `user:password`) |
| `502` / `503` au premier appel | Démarrage à froid : le service s'éteint après 30 min d'inactivité | Réessayer une fois après 2 s — le premier appel le réveille (~1 s) |
| `413` | Fichier > 24 GB | Découper le fichier source |
| `429` | Trop de requêtes | Ralentir le polling (2-5 s entre chaque) |
| `status: failed` avec `CUDA_ERROR_OUT_OF_MEMORY` dans `error` | Le GPU est partagé avec d'autres charges ; ponctuellement saturé | **Relancer le même job** après 30-60 s — l'échec est transitoire |
| `status: failed` avec autre message ffmpeg | Fichier source illisible ou corrompu | Vérifier le fichier avec `ffprobe` en local |

## Sécurité — les trois interdits

1. Ne jamais committer l'identifiant dans un dépôt git (utiliser une variable
   d'environnement ou un `.env` ignoré par git).
2. Ne jamais l'écrire dans un log, un ticket, un message ou une capture d'écran.
3. Ne jamais le partager à un tiers — chaque utilisateur reçoit son propre
   identifiant, révocable individuellement. En cas de fuite suspectée,
   prévenir l'administrateur qui le révoquera.

## Référence complète

La spécification exhaustive de l'API (types TypeScript, client complet,
stratégie de retry, benchmarks) se trouve dans `AGENTS.md` à la racine du
dépôt `transcode-service`.
