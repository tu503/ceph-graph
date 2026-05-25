# ceph-graph

FalkorDB knowledge-graph of the homelab Ceph cluster (`fsid f64f9c1f-c1d5-447b-ae97-dfa92dec9bde`, single host `sm3`, 9 OSDs).

Captures pools, PGs, OSDs, hosts, disks, volumes (CephFS + RBD) and a 100-row-per-pool object sample so blast-radius and capacity questions can be answered with Cypher instead of `ceph` CLI gymnastics.

Graph is hosted at `falkordb.falkordb.svc.cluster.local:6379`, graph key `ceph-topology`. Browser UI at `<node>:22519`.

## Schema

```
(Cluster)-[:HAS_HOST]->(Host)
(Cluster)-[:HAS_POOL]->(Pool)
(Host)-[:HAS_DISK]->(Disk)
(OSD)-[:RUNS_ON]->(Host)
(OSD)-[:BACKED_BY]->(Disk)
(Pool)-[:HAS_PG]->(PG)
(PG)-[:MAPPED_TO {role, idx}]->(OSD)        # role = primary | replica
(Volume)-[:USES_DATA_POOL]->(Pool)          # CephFS
(Volume)-[:USES_METADATA_POOL]->(Pool)      # CephFS
(Volume)-[:IN_POOL]->(Pool)                 # RBD images
(Pool)-[:CONTAINS_OBJECT]->(Object)         # ≤100 sample per pool
```

Snapshot taken 2026-05-25: 1 Cluster · 1 Host · 9 Disks · 9 OSDs · 24 Pools · 865 PGs · 2722 PG↔OSD edges · 16 Volumes · 1317 sampled Objects.

## Layout

```
build_ingest.py    # turn data/ into ingest.redis
refresh.sh         # re-dump ceph state + rebuild ingest.redis
queries.cypher     # 28 operational queries (capacity, skew, blast-radius, …)
data/              # raw ceph CLI dumps (committed for offline rebuild)
  pools.json
  osd_tree.json    osd_metadata.json    osd_df.json
  pg_dump.json
  df.json          fs.json    cephfs_subvolumes.json
  rbd_images.txt   pool_names.txt
  object_samples/  # 100 obj names per pool (sampled, not exhaustive)
```

## Rebuild from scratch

```sh
# 1. Re-dump ceph state and regenerate ingest.redis (run where `ceph` works — e.g. sm3)
./refresh.sh

# 2. Apply to FalkorDB
POD=$(kubectl -n falkordb get pod -l app=falkordb -o name | head -1 | cut -d/ -f2)
kubectl cp ingest.redis falkordb/$POD:/tmp/ingest.redis
kubectl -n falkordb exec $POD -- sh -c \
  'redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning < /tmp/ingest.redis'
```

`build_ingest.py` is idempotent — it issues `GRAPH.DELETE ceph-topology` first.

## Querying

See `queries.cypher` for 28 ready-made operational queries grouped by:

- **Capacity** — top pools by bytes, footprint by application/zone, raw disk capacity
- **PG distribution / skew** — PG count per OSD, primary-PG skew (read load), drift vs configured `pg_num`
- **Health** — non-clean PGs, OSDs not `up`, `min_size == size` pools (no degraded-write tolerance), autoscale-off pools
- **Blast radius** — *if disk X dies, which volumes degrade?*; *if OSD X dies, how many PGs lose primary?*; single-OSD primary bottlenecks
- **Volume→Disk paths** — full subgraph render for the browser UI
- **Inventory** — pool config table, OSD/disk inventory
- **Object samples** — sample coverage per pool, RBD-image grouping via `rbd_data.<image_id>.*` prefix

One-liner:

```sh
kubectl -n falkordb exec -i <pod> -- \
  redis-cli -a <password> --no-auth-warning GRAPH.QUERY ceph-topology \
  "MATCH (p:Pool) RETURN p.name, p.bytes_used ORDER BY p.bytes_used DESC LIMIT 5"
```

## Caveats

- **Snapshot, not live.** Counts (`p.objects`, `p.bytes_used`) and PG states are frozen at refresh time. For live recovery / IOPS / latency use `ceph -s`, `ceph osd df`, or Prometheus.
- **Objects are sampled (≤100/pool).** Use `p.objects` on the Pool node for the true count; `(p)-[:CONTAINS_OBJECT]->(o)` is for illustrative queries.
- **PG↔Object mapping is not materialized.** Every object hashes to a specific PG via `ceph osd map <pool> <obj>`, but that wasn't computed at ingest. Same for RBD object → image (the `rbd_data.<image_id>.*` prefix encodes the image).
- **Single-host cluster:** the Host layer is a degenerate 1-node fan-in (`sm3`). Schema supports multi-host the moment another host is added.
