import asyncio
import os
import socket
import docker
import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()
docker_client = docker.from_env()

CONTROL_PLANE = os.getenv("CONTROL_PLANE_URL", "http://localhost:8000")
NAME = socket.gethostname()
URL = f"http://{NAME}:5051"


# ── Models ────────────────────────────────────────────────────────────────────

class ContainerIn(BaseModel):
    image: str
    name: str


# ── Container endpoints ───────────────────────────────────────────────────────

@app.post("/containers")
def create_container(c: ContainerIn):
    try:
        container = docker_client.containers.run(
            c.image,
            name=c.name,
            detach=True,
        )
        print(f"Started container: {c.name} ({container.id[:12]})")
        return {"container_id": container.id[:12]}
    except docker.errors.APIError as e:
        raise HTTPException(500, str(e))


@app.get("/containers")
def list_containers():
    containers = docker_client.containers.list()
    return [
        {"id": c.id[:12], "name": c.name, "status": c.status}
        for c in containers
    ]


# ── Registration + heartbeat ──────────────────────────────────────────────────

async def register():
    async with httpx.AsyncClient() as client:
        for attempt in range(10):
            try:
                await client.post(
                    f"{CONTROL_PLANE}/nodes/register",
                    json={"name": NAME, "url": URL},
                )
                print(f"Registered as {NAME} → {URL}")
                return
            except Exception as e:
                print(f"Registration failed (attempt {attempt + 1}): {e}")
                await asyncio.sleep(2)
    print("Could not register with control plane")


async def heartbeat_loop():
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await client.post(
                    f"{CONTROL_PLANE}/nodes/heartbeat",
                    json={"name": NAME, "url": URL},
                )
            except Exception:
                pass
            await asyncio.sleep(5)


@app.on_event("startup")
async def startup():
    await register()
    asyncio.create_task(heartbeat_loop())
