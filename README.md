# Motor distribuido de liquidación de pagos con etcd

Trabajo práctico de Sistemas Distribuidos. Simula un procesador de pagos por lotes coordinado con **etcd** para asegurar que haya un solo worker activo a la vez y recuperación automática ante caídas.

## Qué levanta el entorno

Con `docker-compose.yml` se crean 7 contenedores en la red interna `etcd-net`:

- `etcd1`, `etcd2`, `etcd3`: clúster etcd de 3 nodos con Raft (quórum de 2, tolera la caída de 1 nodo).
- `worker1`, `worker2`, `worker3`: procesos en Python que compiten por el liderazgo en `/pagos/eleccion/lider` y guardan el último lote en `/pagos/ultimo_lote`.
- `dashboard`: interfaz web en Flask en `http://localhost:5000` para ver el estado de Raft, los workers y los eventos en vivo.

## Requisitos

- Docker y Docker Compose v2

## Cómo correrlo

Levantar el clúster:

```bash
docker compose up --build
```

Abrir el dashboard en el navegador:

```text
http://localhost:5000
```

Para seguir los logs de los workers en otra terminal:

```bash
docker compose logs -f worker1 worker2 worker3
```

Para bajar todo y limpiar los volúmenes (vuelve los lotes a `#1`):

```bash
docker compose down -v
```

## Modos de conexión

Por defecto (`MODO_PRODUCCION=false`) cada worker apunta a un único nodo etcd (`worker-1 -> etcd1`, `worker-2 -> etcd2`, `worker-3 -> etcd3`) para forzar el failover cuando se cae el nodo del líder.

Si se quiere correr con multi-endpoint (los workers conocen los 3 nodos y reconectan a otro nodo sano sin perder el liderazgo):

```bash
MODO_PRODUCCION=true docker compose up -d
```

Para volver al modo 1 a 1:

```bash
MODO_PRODUCCION=false docker compose up -d
```

## Pruebas

1. **Ver estado de Raft en el clúster**

```bash
docker exec etcd1 etcdctl endpoint status --cluster --write-out=table
```

2. **Caída del worker líder** (reemplazar `worker2` por el que esté como líder)

```bash
docker stop worker2
```

A los 5 segundos vence el lease, otro worker toma el mando y sigue desde el lote siguiente. Para volver a levantarlo en standby:

```bash
docker start worker2
```

3. **Caída de un nodo etcd**

```bash
docker stop etcd1
```

Con 2/3 nodos sigue habiendo quórum y Raft elige nuevo líder. En modo 1 a 1 el worker que apuntaba a ese nodo queda offline y el liderazgo pasa a otro worker; en modo producción el líder reconecta a un nodo sano y sigue operando.

4. **Pérdida de quórum (CAP)**

Con `etcd1` todavía caído, detener un segundo nodo:

```bash
docker stop etcd3
```

Al quedar 1/3 nodos el clúster se bloquea para mantener consistencia. Al levantar al menos un nodo (`docker start etcd1`), recupera quórum y los pagos se retoman solos.