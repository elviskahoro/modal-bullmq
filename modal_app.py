"""Deploy the coordinator: `modal deploy modal_app.py`.
Create the secret first: `modal secret create modal-bullmq MODAL_BULLMQ_TOKEN=<random>`.
Clients: `new HttpStore("<web url>", token)`, then `setDefaultStore(...)`."""
import os
import subprocess

import modal

app = modal.App("modal-bullmq")
vol = modal.Volume.from_name("modal-bullmq-data", create_if_missing=True)
image = (
    modal.Image.debian_slim(python_version="3.12")
    .apt_install("curl")
    .run_commands("curl -fsSL https://deb.nodesource.com/setup_22.x | bash - && apt-get install -y nodejs")
    .add_local_dir("dist", "/app/dist")
    .add_local_file("package.json", "/app/package.json")
)


@app.function(
    image=image, volumes={"/data": vol}, secrets=[modal.Secret.from_name("modal-bullmq")],
    min_containers=1, max_containers=1, timeout=24 * 3600,
)
@modal.web_server(8080, startup_timeout=60)
def coordinator():
    # Exactly one container keeps every Store operation atomic. State is
    # snapshotted to the Volume every 2s and on SIGTERM.
    subprocess.Popen(["node", "/app/dist/server.js"], env={"PORT": "8080", "SNAPSHOT_PATH": "/data/state.json", **os.environ})
