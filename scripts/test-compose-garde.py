"""Verifie le RENDU de docker-compose.yml (04/12/2026, plafond NVENC global a un encodage).

Le conteneur de l'API lance son ffmpeg par le garde de l'hote, et les deux montages sont OBLIGATOIRES
(create_host_path: false) : sinon Docker cree un dossier prive vide et le plafond disparait sans bruit.
Sans Docker daemon :  docker compose -f docker-compose.yml config --format json | python3 scripts/test-compose-garde.py
"""
import json
import sys

s = json.load(sys.stdin)["services"]["ffmpeg"]
env, vols = s.get("environment", {}), s.get("volumes", [])
ko = []
attendu_env = {"FFMPEG_BIN": "/opt/nvenc-guard/ffmpeg", "NVENC_GUARD_REAL": "/usr/local/bin/ffmpeg",
               "NVENC_GUARD_TIMEOUT": "0"}
for k, v in attendu_env.items():
    if env.get(k) != v:
        ko.append("env %s=%r, attendu %r" % (k, env.get(k), v))
for src, dst, ro in (("/run/lock/nvenc", "/run/lock/nvenc", False),
                     ("/usr/local/bin/ffmpeg", "/opt/nvenc-guard/ffmpeg", True)):
    m = next((v for v in vols if v.get("target") == dst), None)
    if not m:
        ko.append("montage %s absent" % dst)
        continue
    if m.get("type") != "bind" or m.get("source") != src:
        ko.append("%s : %s depuis %s" % (dst, m.get("type"), m.get("source")))
    if m.get("bind", {}).get("create_host_path") is not False:
        ko.append("%s : create_host_path n'est pas false" % dst)
    if bool(m.get("read_only")) != ro:
        ko.append("%s : read_only=%s, attendu %s" % (dst, m.get("read_only"), ro))
print("\n".join(ko) if ko else "compose conforme : garde de l'hote, verrou partage, montages obligatoires")
sys.exit(1 if ko else 0)
