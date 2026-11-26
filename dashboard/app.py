import json
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from flask import Flask, jsonify, render_template
import etcd3

app = Flask(__name__)

# nodos y workers configurados en docker-compose
ETCD_NODES = ["etcd1", "etcd2", "etcd3"]
EXPECTED_WORKERS = [
    {"id": "worker-1", "etcd_node": "etcd1"},
    {"id": "worker-2", "etcd_node": "etcd2"},
    {"id": "worker-3", "etcd_node": "etcd3"},
]

# guarda el estado anterior para detectar cambios en el log
prev_state = {"nodes": {}, "workers": {}, "leader": None, "quorum": None, "last_batch_id": 0}
event_log = []


def add_event(tipo, mensaje):
    # mantiene solo los ultimos 20 eventos
    ts = datetime.now().strftime("%H:%M:%S")
    event_log.insert(0, {"ts": ts, "tipo": tipo, "mensaje": mensaje})
    del event_log[20:]


def check_etcd_node(host):
    # consulta el estado de raft con timeout corto para no trabar la web si un nodo cayo
    try:
        client = etcd3.client(host=host, port=2379, timeout=1)
        status = client.status()
        leader_name = getattr(status.leader, "name", "") if status.leader else ""
        return {
            "name": host,
            "online": True,
            "is_raft_leader": leader_name == host,
            "raft_term": status.raft_term,
            "raft_index": status.raft_index,
        }
    except Exception:
        return {
            "name": host,
            "online": False,
            "is_raft_leader": False,
            "raft_term": "-",
            "raft_index": "-",
        }


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/estado")
def api_estado():
    # consulta los 3 nodos en paralelo para no acumular timeouts
    with ThreadPoolExecutor(max_workers=3) as executor:
        nodes = list(executor.map(check_etcd_node, ETCD_NODES))

    online_nodes = [n for n in nodes if n["online"]]
    # con 3 nodos se necesitan al menos 2 para tener quorum
    quorum = len(online_nodes) >= 2

    worker_leader = None
    active_workers = set()
    ultimo_lote = None

    # sin quorum etcd rechaza lecturas linealizables
    if quorum:
        for node in online_nodes:
            try:
                client = etcd3.client(host=node["name"], port=2379, timeout=1)

                val_leader, _ = client.get("/pagos/eleccion/lider")
                if val_leader:
                    worker_leader = val_leader.decode("utf-8")

                for val, meta in client.get_prefix("/pagos/workers/"):
                    data = json.loads(val.decode("utf-8"))
                    active_workers.add(data["worker"])

                val_lote, _ = client.get("/pagos/ultimo_lote")
                if val_lote:
                    ultimo_lote = json.loads(val_lote.decode("utf-8"))
                break  # con consultar un nodo sano alcanza
            except Exception:
                quorum = False

    # cruza los workers esperados contra los que tienen heartbeat activo
    workers = []
    for w in EXPECTED_WORKERS:
        wid = w["id"]
        is_online = wid in active_workers and quorum
        role = "OFFLINE"
        if is_online:
            role = "LÍDER" if wid == worker_leader else "STANDBY"
        workers.append({
            "id": wid,
            "etcd_node": w["etcd_node"],
            "online": is_online,
            "role": role,
        })

    # registro de cambios de estado para el panel de eventos
    for n in nodes:
        prev = prev_state["nodes"].get(n["name"])
        if prev is not None and prev != n["online"]:
            if n["online"]:
                add_event("ok", f"Nodo {n['name']} recuperó conexión.")
            else:
                add_event("error", f"Nodo {n['name']} CAÍDO.")
        prev_state["nodes"][n["name"]] = n["online"]

    if prev_state["quorum"] is not None and prev_state["quorum"] != quorum:
        if quorum:
            add_event("ok", "Quórum Raft restaurado. El clúster acepta escrituras.")
        else:
            add_event("error", "SIN QUÓRUM RAFT (< 2 nodos). Clúster bloqueado.")
    prev_state["quorum"] = quorum

    if worker_leader and prev_state["leader"] != worker_leader:
        add_event("info", f"Elección completada: {worker_leader} es el nuevo LÍDER de pagos.")
        prev_state["leader"] = worker_leader
    elif not worker_leader and prev_state["leader"] is not None:
        add_event("warn", "Sin líder de pagos activo (esperando elección o quórum).")
        prev_state["leader"] = None

    if ultimo_lote and ultimo_lote["lote_id"] != prev_state["last_batch_id"]:
        prev_state["last_batch_id"] = ultimo_lote["lote_id"]

    return jsonify({
        "quorum": quorum,
        "online_etcd_count": len(online_nodes),
        "nodes": nodes,
        "workers": workers,
        "worker_leader": worker_leader,
        "ultimo_lote": ultimo_lote,
        "eventos": event_log,
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)