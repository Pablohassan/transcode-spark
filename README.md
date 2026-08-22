# transcode-service

Service de transcodage video on-demand exploitant le hardware NVENC GB10 (Blackwell)
du DGX Spark A (192.168.1.31). API HTTP REST avec auth Basic via reverse proxy nginx.

## Architecture

```
Internet --HTTPS--> Freebox --DNAT 443--> VIP .200 -> Pi nginx .60
                                                              |
                                                              v HTTP plain LAN
                                              Spark A .31:8000
                                              transcode-waker (Bun+Hono)
                                              scale-to-zero (idle 30 min)
                                                              |
                                                              v http://127.0.0.1:8001
                                              container ffmpeg
                                              NVENC GB10 (Blackwell)
                                              MAX_CONCURRENT_JOBS=3
```

### Deuxieme voie d'acces : pipe SSH direct (depuis 2026-08-21)

En plus de l'API HTTPS, le Spark expose NVENC via un pipe SSH: stdin -> NVENC -> stdout,
sans jamais toucher le disque.

```bash
cat film.mkv | ssh spark 'ffmpeg -hwaccel cuda -hwaccel_output_format cuda -i pipe:0 \
    -map 0:v:0 -c:v h264_nvenc -preset p5 -cq 23 -f matroska pipe:1' > video_h264.mkv
```

Ce que ce chemin supprime par rapport a l'API HTTPS : le staging disque
(`incoming/` + `output/`), le parse multipart en memoire, la limite de 24 GB, la
terminaison TLS sur le Pi, et la gestion manuelle de la back-pressure — le kernel s'en
charge de bout en bout.

Le Pi n'est volontairement **pas** sur ce chemin. Son Cortex-A72 n'a aucune extension
crypto (`Features` = `fp asimd evtstrm crc32 cpuid`), d'ou les ~460 Mbps TLS par coeur
mesures ; le Spark a l'AES materiel (`aes pmull sha2 sha3 sha512 sveaes`) sur 20 coeurs.
Le lien direct evite donc un chiffrement logiciel au milieu du flux.

Les deux voies coexistent : l'API pour l'usage multi-utilisateurs avec file d'attente et
suivi de progression, le pipe SSH pour le debit et la composabilite. L'acces SSH est
nominatif, par cle uniquement, sur un compte non privilegie sans port-forward ni agent
forwarding, avec des plafonds cgroup. Les parametres de connexion sont transmis
directement aux utilisateurs concernes ; la configuration detaillee n'est pas publiee.

**Limite connue** : la creation d'un contexte CUDA peut echouer en
`CUDA_ERROR_OUT_OF_MEMORY` quand la memoire libre de l'hote passe sous ~3 GB (les vLLM
co-resident occupent ~84 GiB sur 121). L'echec est instantane et transitoire — un retry
suffit. Cote API HTTPS, le garde-fou `MEM_MIN_AVAILABLE_GIB` couvre ce cas ; cote pipe
SSH, prevoir un retry dans le script client.

## Composants

| Dossier | Role | Tourne ou |
|---|---|---|
| `docker/Dockerfile` | Image de BASE (compile ffmpeg+NVENC + runtime CUDA + Bun). Rare | Build sur Spark A |
| `docker/Dockerfile.app` | Image applicative (couche de code sur la base). Build quotidien | Build sur Spark A |
| `app/` | Code Hono+Bun (TS) dans le container | Container ffmpeg sur Spark A |
| `waker/` | Service Bun+Hono systemd toujours up qui orchestre le container | Host Spark A (`/home/pablo/transcode-waker/`) |
| `nginx/` | Config nginx reverse proxy | Pi nginx .60 (`/etc/nginx/sites-enabled/`) |
| `scripts/` | Deploy + helpers + wrapper bash client | Lance depuis ton poste |
| `docker-compose.yml` | Orchestration du container ffmpeg | Spark A |
| `/home/pablo/transcode-data/` | Donnees (`incoming/`, `output/`, `state/`), bind-montees sur `/data` | Host Spark A |

### Qui transporte les octets

Le waker **ne proxifie que l'upload**. Il sert les downloads directement depuis
`transcode-data/output/` en zero-copy (`Bun.file`), parce qu'aucune strategie de
proxy en JS ne propage la backpressure du socket client: mesure du 2026-08-12,
1 GB vers un client bride, RSS du proxy 1.1 GB a 2.7 GB selon la variante (identique
en Bun 1.1.42 et 1.3.14) contre **46 MiB, plat** pour le chemin fichier-local. C'est
ce qui a fait oom-kill le waker en plein download et livre des fichiers tronques
sous un HTTP 200. Detail et chiffres: `serveLocalOutput()` dans `waker/src/main.ts`.

Corollaire: le sens upload (client lent -> container rapide) reste proxifie sans
risque, rien ne s'y accumule.

## Endpoints API

```
POST   /jobs                   multipart upload + params codec -> {job_id, status}
GET    /jobs/{job_id}          -> {status, progress, eta}
GET    /jobs/{job_id}/output   streaming download du resultat
DELETE /jobs/{job_id}          cleanup input + output + entry
GET    /codecs                 liste des codecs/preset disponibles
GET    /health                 healthcheck (utilise par waker)
GET    /waker/health           public, monitoring externe (sans auth)
GET    /waker/status           etat detaille waker + container
```

## Configuration optimale (mesure empirique 2026-05-25)

- 1 Spark + `MAX_CONCURRENT_JOBS=3` + PARALLEL=4 client = **3.28-3.42 OK/min** sur 576p PAL -> H.264 480p
- Upload moyen 13 s/fichier, wall median 60 s/fichier
- Client wrapper bash force HTTP/1.1 (gain x7.8 sur upload concurrent vs HTTP/2)
- nginx: `client_max_body_size 24G`, rate limit 600 r/m burst 50
- Waker: `maxRequestBodySize 24 GB` (override Bun default 128 MB)

## Scale-to-zero

- Container ne tourne pas en permanence
- 1er appel API -> waker fait `docker compose up -d` (cold start ~700 ms)
- Pendant l'activite, container reste up
- Apres 30 min sans requete -> waker fait `docker compose stop`
- VRAM/RAM/CPU libere automatiquement

## Deploy

Voir `scripts/deploy.sh`. Workflow:

1. Edit code sur Mac (ce repo)
2. `./scripts/deploy.sh` -> rsync vers Spark A `/home/pablo/transcode-service/`
3. SSH Spark A -> `docker compose build` (si Dockerfile change) ou `docker compose up -d` (si docker-compose ou env change)
4. `sudo systemctl restart transcode-waker.service` (si waker change)
5. Test: `curl https://transcode.agi-so.fr/waker/health`

## Securite

- Basic Auth nginx (htpasswd `/etc/nginx/.htpasswd-transcode`), un credential **par utilisateur** :
  - Entrée Vault par utilisateur : `secret/transcode-<user>` avec champs `username` + `password`
    (le client assemble `TRANSCODE_API_AUTH='<username>:<password>'`). Historique : `secret/transcode-spark`.
  - Ajout : `ssh -t pablito@192.168.1.60 'sudo htpasswd /etc/nginx/.htpasswd-transcode <user>'`
  - Revocation : `sudo htpasswd -D /etc/nginx/.htpasswd-transcode <user>` (pas de reload nginx)
  - Utilisateurs actifs (2026-08-10) : `transcode` (operateur), `lazone`
- TLS Let's Encrypt auto-renew
- Container Docker isole (pas d'acces au reste du LAN)
- Volume /data isole (pas de bind mount sur chemins sensibles)
- Quota: `client_max_body_size 24G`, `proxy_read_timeout 7200s`

## Code cluster A+B (dormant)

Le repo contient aussi un code de cluster 2-Sparks (waker orchestrator + worker,
dispatcher ETA-based, mapping jobId->backend, lien direct ConnectX-7 200 Gbps).
**Inactif par defaut** apres mesures montrant un gain net trop faible (+4.3 %)
pour un single client uploader, faute de refonte API async (pipeline HTTP couple
upload+transcode+download empeche les 2 chips NVENC d'etre sustained simultanement).

**Reactivation utile uniquement si multi-client** (2 fibres distinctes uploadant
en parallele). Etapes :

```bash
# 1. Spark B container up
ssh pablo@192.168.1.59 'cd /home/pablo/transcode-service && docker compose up -d'
# 2. Waker A en mode orchestrator (sudo sur Spark A)
ssh -t pablo@192.168.1.31 'sudo cp /home/pablo/transcode-waker/systemd-orchestrator.conf /etc/systemd/system/transcode-waker.service.d/ && sudo systemctl daemon-reload && sudo systemctl restart transcode-waker'
```

Pour redesign vrai 2x throughput cluster: implementer endpoints `/batches` +
workers picking depuis queue async (~6-8h dev).

## Documentation cluster K3s (infra parente)

- Cluster K3s docs: `ssh pablo1@192.168.1.171 'cat ~/CLAUDE.md'`
- Reverse proxy HA: `~/docs/cluster/reverse-proxy-ha.md` sur rpi1
- Spark infra: `~/docs/cluster/spark-infrastructure.md` sur rpi1
