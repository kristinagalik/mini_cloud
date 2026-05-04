import sqlite3
import asyncio
import time
import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()
DB = "cloud.db"


# ── Database setup ────────────────────────────────────────────────────────────

def init_db():
    with sqlite3.connect(DB) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS nodes (
                name      TEXT PRIMARY KEY,
                url       TEXT,
                last_seen REAL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS deployments (
                name     TEXT PRIMARY KEY,
                image    TEXT,
                replicas INTEGER
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS instances (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                deployment_name TEXT,
                container_id    TEXT,
                node_url        TEXT
            )
        """)


# ── Models ────────────────────────────────────────────────────────────────────

class NodeIn(BaseModel):
    name: str
    url: str

class DeploymentIn(BaseModel):
    name: str
    image: str
    replicas: int = 1


# ── Node endpoints ────────────────────────────────────────────────────────────

@app.post("/nodes/register")
def register_node(node: NodeIn):
    with sqlite3.connect(DB) as db:
        db.execute(
            "INSERT OR REPLACE INTO nodes VALUES (?, ?, ?)",
            (node.name, node.url, time.time())
        )
    print(f"Node registered: {node.name} at {node.url}")
    return {"registered": node.name}


@app.post("/nodes/heartbeat")
def heartbeat(node: NodeIn):
    with sqlite3.connect(DB) as db:
        db.execute(
            "UPDATE nodes SET last_seen=? WHERE name=?",
            (time.time(), node.name)
        )
    return {"ok": True}


@app.get("/nodes")
def list_nodes():
    with sqlite3.connect(DB) as db:
        rows = db.execute("SELECT name, url, last_seen FROM nodes").fetchall()
    now = time.time()
    return [
        {"name": r[0], "url": r[1], "healthy": (now - r[2]) < 15}
        for r in rows
    ]


# ── Deployment endpoints ──────────────────────────────────────────────────────

@app.post("/deployments")
def create_deployment(d: DeploymentIn):
    with sqlite3.connect(DB) as db:
        try:
            db.execute(
                "INSERT INTO deployments VALUES (?, ?, ?)",
                (d.name, d.image, d.replicas)
            )
        except sqlite3.IntegrityError:
            raise HTTPException(400, "deployment name already exists")
    return {"created": d.name}


@app.get("/deployments")
def list_deployments():
    with sqlite3.connect(DB) as db:
        deps = db.execute("SELECT name, image, replicas FROM deployments").fetchall()
        result = []
        for name, image, replicas in deps:
            actual = db.execute(
                "SELECT COUNT(*) FROM instances WHERE deployment_name=?", (name,)
            ).fetchone()[0]
            result.append({
                "name": name,
                "image": image,
                "desired": replicas,
                "running": actual,
            })
    return result


# ── Scheduler: pick any healthy node ─────────────────────────────────────────

def pick_node():
    with sqlite3.connect(DB) as db:
        nodes = db.execute(
            "SELECT name, url FROM nodes WHERE last_seen > ?",
            (time.time() - 15,)
        ).fetchall()
    return nodes[0] if nodes else None


# ── Reconciler ────────────────────────────────────────────────────────────────

async def reconcile():
    while True:
        await asyncio.sleep(5)
        with sqlite3.connect(DB) as db:
            deps = db.execute("SELECT name, image, replicas FROM deployments").fetchall()

        for name, image, replicas in deps:
            with sqlite3.connect(DB) as db:
                actual = db.execute(
                    "SELECT COUNT(*) FROM instances WHERE deployment_name=?", (name,)
                ).fetchone()[0]

            if actual < replicas:
                node = pick_node()
                if not node:
                    print("No healthy nodes — skipping")
                    continue
                node_name, node_url = node
                container_name = f"{name}-{actual}"
                try:
                    async with httpx.AsyncClient() as client:
                        r = await client.post(
                            f"{node_url}/containers",
                            json={"image": image, "name": container_name},
                            timeout=30,
                        )
                    container_id = r.json().get("container_id")
                    with sqlite3.connect(DB) as db:
                        db.execute(
                            "INSERT INTO instances (deployment_name, container_id, node_url) "
                            "VALUES (?, ?, ?)",
                            (name, container_id, node_url)
                        )
                    print(f"Created {container_name} on {node_name}")
                except Exception as e:
                    print(f"Reconcile error for {name}: {e}")


@app.on_event("startup")
async def startup():
    init_db()
    asyncio.create_task(reconcile())
