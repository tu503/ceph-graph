#!/usr/bin/env python3
"""Generate a redis-cli command file that builds the ceph-topology graph in FalkorDB.

Reads JSON dumps + object samples from cwd and emits ingest.redis with one
`GRAPH.QUERY ceph-topology '<cypher>'` per line. Designed to be piped through
`redis-cli` inside the FalkorDB pod.

Schema:
    (Cluster)-[:HAS_HOST]->(Host)
    (Cluster)-[:HAS_POOL]->(Pool)
    (Host)-[:HAS_DISK]->(Disk)
    (OSD)-[:RUNS_ON]->(Host)
    (OSD)-[:BACKED_BY]->(Disk)
    (Pool)-[:HAS_PG]->(PG)
    (PG)-[:MAPPED_TO {role, idx}]->(OSD)
    (Volume)-[:USES_DATA_POOL]->(Pool)
    (Volume)-[:USES_METADATA_POOL]->(Pool)
    (Volume)-[:IN_POOL]->(Pool)        # RBD images
    (Pool)-[:CONTAINS_OBJECT]->(Object)
"""
import argparse
import json
import os
import shlex
import sys

GRAPH = "ceph-topology"
CLUSTER_FSID = "f64f9c1f-c1d5-447b-ae97-dfa92dec9bde"
DATA_DIR = "."  # set by main()

def j(v):
    """Cypher-safe literal via JSON encoding (double-quoted strings)."""
    return json.dumps(v, ensure_ascii=False)

def emit(cmds, cypher):
    cmds.append(f"GRAPH.QUERY {GRAPH} {shlex.quote(cypher)}")

def load(path):
    with open(os.path.join(DATA_DIR, path)) as f:
        return json.load(f)

def main():
    global DATA_DIR
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data",
                    help="dir containing pools.json / osd_*.json / pg_dump.json / df.json / fs.json / rbd_images.txt / object_samples/")
    ap.add_argument("--out", default="ingest.redis",
                    help="output redis-cli command file")
    args = ap.parse_args()
    DATA_DIR = args.data_dir

    pools = load("pools.json")
    df = load("df.json")
    osd_tree = load("osd_tree.json")
    osd_meta = load("osd_metadata.json")
    pg_dump = load("pg_dump.json")
    fs = load("fs.json")

    pool_stats = {p["id"]: p["stats"] for p in df["pools"]}
    pool_by_name = {p["pool_name"]: p for p in pools}

    cmds = []

    # Wipe and init
    cmds.append(f"GRAPH.DELETE {GRAPH}")

    # Indexes (FalkorDB supports CREATE INDEX)
    for label, prop in [
        ("Cluster", "fsid"),
        ("Host", "name"),
        ("Disk", "dev_node"),
        ("OSD", "id"),
        ("Pool", "id"),
        ("Pool", "name"),
        ("PG", "pgid"),
        ("Volume", "name"),
        ("Object", "key"),
    ]:
        emit(cmds, f"CREATE INDEX FOR (n:{label}) ON (n.{prop})")

    # Cluster
    emit(cmds, f"CREATE (:Cluster {{fsid:{j(CLUSTER_FSID)}, health:{j('HEALTH_OK')}, "
                f"num_pools:{len(pools)}, num_osds:{len(osd_meta)}}})")

    # Hosts (from OSD tree)
    hosts = {n["name"] for n in osd_tree["nodes"] if n["type"] == "host"}
    for host in sorted(hosts):
        emit(cmds, f"MATCH (c:Cluster {{fsid:{j(CLUSTER_FSID)}}}) "
                   f"CREATE (c)-[:HAS_HOST]->(:Host {{name:{j(host)}}})")

    # Disks + OSDs
    for o in osd_meta:
        oid = o["id"]
        host = o["hostname"]
        dev_node = o.get("bluestore_bdev_dev_node", f"unknown-{oid}")
        devices = o.get("bluestore_bdev_devices", "")
        size = int(o.get("bluestore_bdev_size", 0))
        rotational = o.get("bluestore_bdev_rotational", "0") == "1"
        dev_ids = o.get("device_ids", "")
        dev_paths = o.get("device_paths", "")

        emit(cmds,
            f"MATCH (h:Host {{name:{j(host)}}}) "
            f"CREATE (d:Disk {{dev_node:{j(dev_node)}, devices:{j(devices)}, "
            f"size_bytes:{size}, rotational:{j(rotational)}, "
            f"device_ids:{j(dev_ids)}, device_paths:{j(dev_paths)}}}) "
            f"CREATE (h)-[:HAS_DISK]->(d)"
        )

    # OSDs (with class/weight from tree)
    tree_osds = {n["id"]: n for n in osd_tree["nodes"] if n["type"] == "osd"}
    for o in osd_meta:
        oid = o["id"]
        host = o["hostname"]
        dev_node = o.get("bluestore_bdev_dev_node", f"unknown-{oid}")
        tn = tree_osds.get(oid, {})
        osd_class = tn.get("device_class", o.get("default_device_class", "hdd"))
        weight = float(tn.get("crush_weight", 0))
        status = tn.get("status", "up")
        emit(cmds,
            f"MATCH (h:Host {{name:{j(host)}}}), (d:Disk {{dev_node:{j(dev_node)}}}) "
            f"CREATE (osd:OSD {{id:{oid}, class:{j(osd_class)}, weight:{weight}, "
            f"status:{j(status)}, ceph_version:{j(o.get('ceph_version_short',''))}, "
            f"objectstore:{j(o.get('osd_objectstore',''))}}}) "
            f"CREATE (osd)-[:RUNS_ON]->(h) CREATE (osd)-[:BACKED_BY]->(d)"
        )

    # Pools
    for p in pools:
        pid = p["pool_id"]
        name = p["pool_name"]
        size = p.get("size", 0)
        min_size = p.get("min_size", 0)
        pg_num = p.get("pg_num", 0)
        crush_rule = p.get("crush_rule", 0)
        ec_profile = p.get("erasure_code_profile", "") or ""
        ptype = "erasure" if ec_profile else "replicated"
        autoscale = p.get("pg_autoscale_mode", "")
        apps = list(p.get("application_metadata", {}).keys())
        app = apps[0] if apps else ""
        st = pool_stats.get(pid, {})
        objects = st.get("objects", 0)
        bytes_used = st.get("bytes_used", 0)
        emit(cmds,
            f"MATCH (c:Cluster {{fsid:{j(CLUSTER_FSID)}}}) "
            f"CREATE (p:Pool {{id:{pid}, name:{j(name)}, type:{j(ptype)}, "
            f"size:{size}, min_size:{min_size}, pg_num:{pg_num}, "
            f"crush_rule:{crush_rule}, ec_profile:{j(ec_profile)}, "
            f"autoscale:{j(autoscale)}, application:{j(app)}, "
            f"objects:{objects}, bytes_used:{bytes_used}}}) "
            f"CREATE (c)-[:HAS_POOL]->(p)"
        )

    # PGs + acting-set edges
    pg_stats = pg_dump.get("pg_stats", pg_dump if isinstance(pg_dump, list) else [])
    for pg in pg_stats:
        pgid = pg["pgid"]
        pool_id = int(pgid.split(".")[0])
        state = pg["state"]
        up_primary = pg["up_primary"]
        acting_primary = pg["acting_primary"]
        acting = pg["acting"]
        emit(cmds,
            f"MATCH (p:Pool {{id:{pool_id}}}) "
            f"CREATE (g:PG {{pgid:{j(pgid)}, state:{j(state)}, "
            f"up_primary:{up_primary}, acting_primary:{acting_primary}}}) "
            f"CREATE (p)-[:HAS_PG]->(g)"
        )
        for idx, osd_id in enumerate(acting):
            if osd_id < 0:
                continue
            role = "primary" if osd_id == acting_primary else "replica"
            emit(cmds,
                f"MATCH (g:PG {{pgid:{j(pgid)}}}), (o:OSD {{id:{osd_id}}}) "
                f"CREATE (g)-[:MAPPED_TO {{role:{j(role)}, idx:{idx}}}]->(o)"
            )

    # CephFS volumes
    for vol in fs:
        vname = vol["name"]
        meta_pool = vol["metadata_pool"]
        data_pools = vol.get("data_pools", [])
        emit(cmds,
            f"CREATE (:Volume {{name:{j(vname)}, type:{j('cephfs')}}})"
        )
        emit(cmds,
            f"MATCH (v:Volume {{name:{j(vname)}}}), (p:Pool {{name:{j(meta_pool)}}}) "
            f"CREATE (v)-[:USES_METADATA_POOL]->(p)"
        )
        for dp in data_pools:
            emit(cmds,
                f"MATCH (v:Volume {{name:{j(vname)}}}), (p:Pool {{name:{j(dp)}}}) "
                f"CREATE (v)-[:USES_DATA_POOL]->(p)"
            )

    # RBD images as Volumes (from rbd_images.txt — we ran `rbd ls` per pool)
    rbd_pools = {"rbd-vm": [], "kubernetes": [], "rbd-ec": []}
    rbd_path = os.path.join(DATA_DIR, "rbd_images.txt")
    if os.path.exists(rbd_path):
        current = None
        for line in open(rbd_path):
            line = line.strip()
            if line.startswith("=== rbd images in "):
                current = line.replace("=== rbd images in ", "").replace(" ===", "")
            elif line.startswith("[") and current:
                try:
                    imgs = json.loads(line)
                    rbd_pools[current] = imgs
                except Exception:
                    pass
    for pool, imgs in rbd_pools.items():
        for img in imgs:
            emit(cmds,
                f"MATCH (p:Pool {{name:{j(pool)}}}) "
                f"CREATE (v:Volume {{name:{j(img)}, type:{j('rbd-image')}, pool:{j(pool)}}}) "
                f"CREATE (v)-[:IN_POOL]->(p)"
            )

    # Object samples
    sample_dir = os.path.join(DATA_DIR, "object_samples")
    for fname in sorted(os.listdir(sample_dir)):
        pool = fname[:-4]  # strip .txt
        path = os.path.join(sample_dir, fname)
        objs = [l.strip() for l in open(path) if l.strip()]
        for obj in objs:
            key = f"{pool}/{obj}"
            emit(cmds,
                f"MATCH (p:Pool {{name:{j(pool)}}}) "
                f"CREATE (p)-[:CONTAINS_OBJECT]->(:Object {{key:{j(key)}, "
                f"name:{j(obj)}, pool:{j(pool)}}})"
            )

    # Done — print a summary query at the end
    emit(cmds, "MATCH (n) RETURN labels(n)[0] AS label, count(*) AS n ORDER BY label")

    with open(args.out, "w") as f:
        for c in cmds:
            f.write(c + "\n")

    print(f"wrote {len(cmds)} commands to {args.out}", file=sys.stderr)

if __name__ == "__main__":
    main()
