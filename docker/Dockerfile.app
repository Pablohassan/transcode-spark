# syntax=docker/dockerfile:1.7
#
# Image APPLICATIVE — ne rejoue que la couche de code.
#
# Pourquoi ce second Dockerfile (2026-08-12): docker/Dockerfile compile ffmpeg
# depuis les sources et clone git.videolan.org. Ce host n'atteint plus
# git.videolan.org (connect timeout ~134 s), et le cache de cette couche a fini
# par etre evince -> plus aucun changement de code applicatif ne pouvait etre
# deploye, alors que ffmpeg lui-meme n'avait pas bouge.
#
# Les deux builds sont donc separes:
#   - docker/Dockerfile      = base lourde (ffmpeg + CUDA + Bun). A rejouer
#                              uniquement quand ffmpeg/CUDA/Bun changent, et
#                              seulement depuis un host qui joint videolan.
#   - docker/Dockerfile.app  = ce fichier, utilise par docker-compose au quotidien.
#
# Creer/rafraichir le tag de base a partir de l'image courante:
#   docker tag transcode-ffmpeg:latest transcode-ffmpeg:base
ARG BASE_IMAGE=transcode-ffmpeg:base
FROM ${BASE_IMAGE}

# Les dependances npm vivent deja dans /app/node_modules de l'image de base et
# app/package.json ne change quasiment jamais. On ne relance donc PAS bun install
# ici (le Spark n'a pas d'acces registry garanti); si les dependances changent,
# rebuild l'image de base.
USER root
COPY app/package.json app/tsconfig.json /app/
COPY app/src /app/src
RUN chown -R transcoder:transcoder /app
USER transcoder

WORKDIR /app
EXPOSE 8001

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8001/health || exit 1

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bun", "run", "src/main.ts"]
