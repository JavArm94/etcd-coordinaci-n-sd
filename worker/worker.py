import os
import json
import time
import random
import threading
import etcd3
from datetime import datetime

# configuracion leida desde docker-compose
WORKER_ID = os.getenv("WORKER_ID", "worker-x")
ETCD_HOST = os.getenv("ETCD_HOST", "etcd1")
ETCD_PORT = int(os.getenv("ETCD_PORT", "2379"))
LEASE_TTL = int(os.getenv("LEASE_TTL", "5"))
MODO_PRODUCCION = os.getenv("MODO_PRODUCCION", "false").lower() == "true"

ALL_HOSTS = ["etcd1", "etcd2", "etcd3"]

# claves que usamos en etcd para coordinar el motor de pagos
ELECTION_KEY = "/pagos/eleccion/lider"        # guarda el id del worker lider
PRESENCE_KEY = f"/pagos/workers/{WORKER_ID}"  # presencia del worker para el dashboard
LAST_BATCH_KEY = "/pagos/ultimo_lote"         # ultimo lote liquidado


def log(msg, host=None):
    # imprime con hora y flush para verlo en tiempo real en docker
    ts = datetime.now().strftime("%H:%M:%S")
    nodo = host or ETCD_HOST
    print(f"[{ts}] [{WORKER_ID} @ {nodo}] {msg}", flush=True)


def connect():
    # en modo 1 a 1 solo prueba su nodo asignado
    # en modo produccion prueba primero el suyo y si fallo salta a los otros
    hosts = [ETCD_HOST]
    if MODO_PRODUCCION:
        hosts += [h for h in ALL_HOSTS if h != ETCD_HOST]

    while True:
        for h in hosts:
            try:
                client = etcd3.client(host=h, port=ETCD_PORT, timeout=1)
                client.status()  # chequea que el nodo responda
                return client, h
            except Exception:
                continue
        time.sleep(1)


def heartbeat_loop():
    # hilo secundario para avisar que el worker esta vivo (service discovery)
    # usa un lease de 4s y lo renueva cada 1.5s; si muere el contenedor etcd borra la clave
    while True:
        try:
            c, host_actual = connect()
            lease = c.lease(4)
            c.put(
                PRESENCE_KEY,
                json.dumps({"worker": WORKER_ID, "etcd_node": host_actual}),
                lease=lease,
            )
            while True:
                time.sleep(1.5)
                lease.refresh()  # reinicia el contador de 4 segundos
        except Exception:
            time.sleep(1.5)


def obtener_ultimo_lote(client):
    # lee el ultimo lote guardado para seguir desde el siguiente sin duplicar
    val, _ = client.get(LAST_BATCH_KEY)
    if not val:
        return 0
    return json.loads(val.decode("utf-8")).get("lote_id", 0)


def run_worker():
    # arranca el hilo de presencia en segundo plano
    threading.Thread(target=heartbeat_loop, daemon=True).start()

    client, current_host = connect()
    modo_txt = "produccion (multi-endpoint)" if MODO_PRODUCCION else "1 a 1"
    log(f"Conectado a etcd en modo {modo_txt}. Listo para competir por liderazgo.", current_host)

    while True:
        try:
            # crea un lease con ttl; si dejamos de renovarlo etcd borra la clave
            lease = client.lease(LEASE_TTL)

            # transaccion atomica (compare-and-swap) para evitar split-brain
            # create_revision == 0 quiere decir que la clave no existe todavia
            succeeded, _ = client.transaction(
                compare=[client.transactions.create(ELECTION_KEY) == 0],
                success=[client.transactions.put(ELECTION_KEY, WORKER_ID, lease=lease)],
                failure=[],
            )

            if succeeded:
                # rol lider activo
                log(">>> ASUMÍ EL LIDERAZGO DEL MOTOR DE PAGOS <<<", current_host)
                while True:
                    time.sleep(2)
                    try:
                        # renueva el lease antes de que venzan los 5s
                        lease.refresh()

                        # liquida el siguiente lote y guarda el estado en etcd
                        ultimo_id = obtener_ultimo_lote(client)
                        nuevo_id = ultimo_id + 1
                        monto = round(random.uniform(15000, 120000), 2)
                        lote = {
                            "lote_id": nuevo_id,
                            "procesado_por": WORKER_ID,
                            "nodo_etcd": current_host,
                            "monto_ars": monto,
                            "timestamp": datetime.now().strftime("%H:%M:%S"),
                        }
                        client.put(LAST_BATCH_KEY, json.dumps(lote))
                        log(f"[LÍDER] Lote #{nuevo_id} liquidado (${monto:,.2f} ARS)", current_host)
                    except Exception:
                        if not MODO_PRODUCCION:
                            raise  # en modo 1 a 1 suelta la conexion y deja vencer el lease

                        # en modo produccion salta a otro nodo sano y renueva el mismo lease
                        log(f"Cayo {current_host}. Reconectando a otro nodo etcd...", current_host)
                        client, current_host = connect()

                        # chequea que el liderazgo no haya vencido mientras reconectaba
                        val, _ = client.get(ELECTION_KEY)
                        if not val or val.decode("utf-8") != WORKER_ID:
                            raise RuntimeError("el liderazgo expiro durante la reconexion")

                        lease = etcd3.Lease(lease.id, LEASE_TTL, etcd_client=client)
                        lease.refresh()
                        log(f"Reconexion exitosa a {current_host}. Liderazgo mantenido.", current_host)
            else:
                # rol standby (seguidor)
                val, _ = client.get(ELECTION_KEY)
                lider_actual = val.decode("utf-8") if val else "desconocido"
                log(f"[STANDBY] Líder actual: {lider_actual}. Esperando failover...", current_host)

                # queda escuchando cambios sobre la clave del lider en vez de hacer polling
                events_iterator, cancel = client.watch(ELECTION_KEY)
                for event in events_iterator:
                    # cuando vence el lease del lider anterior, etcd manda un deleteevent
                    if isinstance(event, etcd3.events.DeleteEvent):
                        log("¡Caída del líder detectada! Compitiendo por el liderazgo...", current_host)
                        cancel()  # cierra el watch y vuelve al while para competir
                        break

        except Exception as e:
            # si se cae el nodo etcd o se pierde quorum, reintenta reconectar
            log(f"Error de comunicación con {current_host}: {e}. Reintentando...", current_host)
            time.sleep(2)
            client, current_host = connect()


if __name__ == "__main__":
    run_worker()
