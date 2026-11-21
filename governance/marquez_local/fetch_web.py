"""Get Marquez's built web UI without Docker and without building it.

    python3 fetch_web.py 0.50.0 <target_dir>

The official image marquezproject/marquez-web:<version> holds the build. This reads it
from Docker Hub's registry over HTTPS (anonymous pull token), downloads only the two
layers needed (`COPY . .` for setupProxy.js and package-lock.json, `npm run build` for
dist/, about 11 MB), checks each layer's SHA-256 against its digest, and extracts only
those files. Standard library only.
"""
import hashlib
import io
import json
import sys
import tarfile
import urllib.request
from pathlib import Path

REPO = "marquezproject/marquez-web"
APP = "usr/src/app/"
MANIFESTS = ",".join([
    "application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.docker.distribution.manifest.v2+json", "application/vnd.oci.image.manifest.v1+json"])


def _get(url, token, accept=None, raw=False):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    if accept:
        req.add_header("Accept", accept)
    with urllib.request.urlopen(req, timeout=120) as r:
        data = r.read()
    return data if raw else json.loads(data)


def layers_by_step(version: str):
    """[(layer descriptor, Dockerfile step)] of the linux/amd64 image, plus the token."""
    with urllib.request.urlopen("https://auth.docker.io/token?service=registry.docker.io"
                                f"&scope=repository:{REPO}:pull", timeout=60) as r:
        token = json.load(r)["token"]
    base = f"https://registry-1.docker.io/v2/{REPO}"
    manifest = _get(f"{base}/manifests/{version}", token, MANIFESTS)
    if "manifests" in manifest:   # multi-platform index
        amd64 = next(m for m in manifest["manifests"] if m.get("platform", {}).get("architecture") == "amd64")
        manifest = _get(f"{base}/manifests/{amd64['digest']}", token, amd64["mediaType"])
    config = _get(f"{base}/blobs/{manifest['config']['digest']}", token)
    steps = [h.get("created_by", "") for h in config["history"] if not h.get("empty_layer")]
    return list(zip(manifest["layers"], steps)), token, base


def wanted(member: tarfile.TarInfo) -> bool:
    name = member.name.lstrip("./")
    return (member.isfile() or member.isdir()) and ".." not in Path(name).parts and (
        name.startswith(APP + "dist") or name in {APP + "setupProxy.js", APP + "package-lock.json"})


def fetch(version: str, target: Path) -> None:
    layers, token, base = layers_by_step(version)
    picks = [layer for layer, step in layers if "npm run build" in step or step.startswith("COPY . .")]
    if len(picks) != 2:
        raise SystemExit(f"unexpected image layout for {REPO}:{version}: {[s[:60] for _, s in layers]}")
    target.mkdir(parents=True, exist_ok=True)
    for layer in picks:
        blob = _get(f"{base}/blobs/{layer['digest']}", token, raw=True)
        digest = "sha256:" + hashlib.sha256(blob).hexdigest()
        if digest != layer["digest"]:
            raise SystemExit(f"checksum mismatch for layer {layer['digest']}")
        with tarfile.open(fileobj=io.BytesIO(blob), mode="r:*") as tar:
            for member in filter(wanted, tar.getmembers()):
                member.name = member.name.lstrip("./")[len(APP):]
                tar.extract(member, target)
        print(f"layer {layer['digest'][:19]} ({len(blob) / 1e6:.1f} MB): checksum OK")
    for needed in ("setupProxy.js", "package-lock.json", "dist/index.html"):
        if not (target / needed).exists():
            raise SystemExit(f"{needed} not found in the image layers")


if __name__ == "__main__":
    fetch(sys.argv[1], Path(sys.argv[2]))
