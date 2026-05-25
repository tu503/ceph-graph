// ceph-topology.cypher — operational queries against the FalkorDB `ceph-topology` graph.
//
// Run via:
//   kubectl -n falkordb exec -i falkordb-<pod> -- \
//     redis-cli -a your-secure-password GRAPH.QUERY ceph-topology "<query>"
//
// Snapshot caveat: this graph is a one-shot dump from `ceph` CLI at build time.
// Counts (objects, bytes_used) and PG states are frozen — re-run build_ingest.py
// to refresh. For live recovery/IO state, stick with `ceph -s` / `ceph osd df`.
//
// Schema:
//   (Cluster)-[:HAS_HOST]->(Host)
//   (Cluster)-[:HAS_POOL]->(Pool)
//   (Host)-[:HAS_DISK]->(Disk)
//   (OSD)-[:RUNS_ON]->(Host)
//   (OSD)-[:BACKED_BY]->(Disk)
//   (Pool)-[:HAS_PG]->(PG)
//   (PG)-[:MAPPED_TO {role,idx}]->(OSD)         // role = primary | replica
//   (Volume)-[:USES_DATA_POOL]->(Pool)          // CephFS
//   (Volume)-[:USES_METADATA_POOL]->(Pool)      // CephFS
//   (Volume)-[:IN_POOL]->(Pool)                 // RBD
//   (Pool)-[:CONTAINS_OBJECT]->(Object)         // sample ≤100/pool


// ─── CAPACITY ───────────────────────────────────────────────────────────────

// Q1. Top pools by bytes used
MATCH (p:Pool)
RETURN p.name, p.type, p.application, p.objects, p.bytes_used
ORDER BY p.bytes_used DESC LIMIT 10;

// Q2. Bytes + objects rolled up by application (rbd, cephfs, rgw, mgr, ...)
MATCH (p:Pool)
RETURN coalesce(p.application,'(none)') AS app,
       count(*) AS pools,
       sum(p.objects) AS objects,
       sum(p.bytes_used) AS bytes
ORDER BY bytes DESC;

// Q3. Replicated vs erasure footprint
MATCH (p:Pool)
RETURN p.type, count(*) AS pools, sum(p.bytes_used) AS bytes, sum(p.objects) AS objects;

// Q4. Raw disk capacity by host
MATCH (h:Host)-[:HAS_DISK]->(d:Disk)
RETURN h.name, count(d) AS disks,
       sum(d.size_bytes)/1099511627776.0 AS total_tib;

// Q5. RGW zone footprint (zone is the prefix before the first dot)
MATCH (p:Pool) WHERE p.name CONTAINS 'rgw'
WITH split(p.name,'.')[0] AS zone, p
RETURN zone, count(p) AS pools, sum(p.bytes_used) AS bytes, sum(p.objects) AS objects
ORDER BY bytes DESC;


// ─── PG DISTRIBUTION / SKEW ─────────────────────────────────────────────────

// Q6. Total PG count per OSD (storage load)
MATCH (osd:OSD)<-[:MAPPED_TO]-(g:PG)
RETURN osd.id, osd.class, count(g) AS pg_count
ORDER BY pg_count DESC;

// Q7. Primary PG count per OSD (read load — primaries handle client reads)
MATCH (osd:OSD)<-[:MAPPED_TO {role:'primary'}]-(g:PG)
RETURN osd.id, count(g) AS primary_pgs
ORDER BY primary_pgs DESC;

// Q8. Per-pool PG count vs configured pg_num (drift detection)
MATCH (p:Pool)-[:HAS_PG]->(g:PG)
RETURN p.name, p.pg_num AS configured, count(g) AS actual,
       (count(g) - p.pg_num) AS drift
ORDER BY abs(count(g) - p.pg_num) DESC;

// Q9. PGs per (pool, osd) — where does a pool's data sit?
MATCH (p:Pool {name:'cephfs_data'})-[:HAS_PG]->(g:PG)-[:MAPPED_TO]->(osd:OSD)
RETURN osd.id, count(g) AS pg_count
ORDER BY osd.id;


// ─── HEALTH ─────────────────────────────────────────────────────────────────

// Q10. PGs not active+clean
MATCH (g:PG) WHERE g.state <> 'active+clean'
RETURN g.state, count(*) AS n, collect(g.pgid)[..10] AS sample_pgids
ORDER BY n DESC;

// Q11. OSDs not up
MATCH (osd:OSD) WHERE osd.status <> 'up'
RETURN osd.id, osd.status, osd.class;

// Q12. Pools with autoscale OFF (you own PG sizing manually)
MATCH (p:Pool) WHERE p.autoscale = 'off'
RETURN p.name, p.pg_num, p.objects, p.bytes_used
ORDER BY p.bytes_used DESC;

// Q13. Pools where min_size = size (no degraded-write tolerance)
MATCH (p:Pool) WHERE p.min_size = p.size
RETURN p.name, p.type, p.size, p.min_size;


// ─── BLAST-RADIUS / FAILURE-DOMAIN ──────────────────────────────────────────

// Q14. If disk X dies, what volumes are touched?
MATCH (d:Disk {devices:'sdq'})<-[:BACKED_BY]-(:OSD)
      <-[:MAPPED_TO]-(:PG)<-[:HAS_PG]-(p:Pool)<-[vrel]-(v:Volume)
RETURN DISTINCT v.name, v.type, p.name, type(vrel) AS link
ORDER BY v.type, v.name;

// Q15. If OSD X dies, how many PGs become degraded (and how many lose primary)?
MATCH (osd:OSD {id:5})<-[m:MAPPED_TO]-(g:PG)
RETURN m.role, count(g) AS pgs;

// Q16. Disks ranked by "how many volumes' bytes ride them"
MATCH (d:Disk)<-[:BACKED_BY]-(:OSD)<-[:MAPPED_TO]-(:PG)<-[:HAS_PG]-(:Pool)<-[]-(v:Volume)
RETURN d.devices, d.dev_node, count(DISTINCT v) AS volumes
ORDER BY volumes DESC;

// Q17. OSDs that primary the most distinct pools (concentration of read load)
MATCH (osd:OSD)<-[:MAPPED_TO {role:'primary'}]-(:PG)<-[:HAS_PG]-(p:Pool)
RETURN osd.id, count(DISTINCT p) AS pools_primaried, count(*) AS primary_pgs
ORDER BY pools_primaried DESC;

// Q18. Pools where every PG primary lands on the same OSD (single-OSD bottleneck)
MATCH (p:Pool)-[:HAS_PG]->(:PG)-[:MAPPED_TO {role:'primary'}]->(osd:OSD)
WITH p, collect(DISTINCT osd.id) AS primary_osds
WHERE size(primary_osds) = 1
RETURN p.name, primary_osds[0] AS sole_primary_osd;


// ─── VOLUME → DISK PATHS ────────────────────────────────────────────────────

// Q19. Full storage path for a named RBD image (render in browser UI)
MATCH path = (v:Volume {name:'csi-vol-05d8075d-6978-4582-b912-7bb83013b0bc'})
             -[:IN_POOL]->(:Pool)-[:HAS_PG]->(:PG)
             -[:MAPPED_TO]->(:OSD)-[:BACKED_BY]->(:Disk)
RETURN path LIMIT 30;

// Q20. CephFS data path, primaries only
MATCH path = (v:Volume {type:'cephfs'})-[:USES_DATA_POOL]->(:Pool)
             -[:HAS_PG]->(:PG)-[:MAPPED_TO {role:'primary'}]->(:OSD)-[:BACKED_BY]->(:Disk)
RETURN path LIMIT 30;

// Q21. Disks holding any piece of a named volume, with PG count weight
MATCH (v:Volume {name:'cephfs'})-[]->(p:Pool)
      -[:HAS_PG]->(g:PG)-[:MAPPED_TO]->(:OSD)-[:BACKED_BY]->(d:Disk)
RETURN d.devices, count(DISTINCT g) AS pg_count
ORDER BY pg_count DESC;


// ─── INVENTORY ──────────────────────────────────────────────────────────────

// Q22. Volume count per pool (by role)
MATCH (p:Pool)<-[r]-(v:Volume)
RETURN p.name, type(r) AS role, count(v) AS volumes
ORDER BY p.name, role;

// Q23. Pool config table (replication / EC / app)
MATCH (p:Pool)
RETURN p.id, p.name, p.type, p.size, p.min_size, p.pg_num,
       p.application, coalesce(p.ec_profile,'') AS ec_profile, p.autoscale
ORDER BY p.id;

// Q24. OSD inventory with disk + size
MATCH (osd:OSD)-[:BACKED_BY]->(d:Disk), (osd)-[:RUNS_ON]->(h:Host)
RETURN osd.id, osd.class, osd.status, h.name AS host,
       d.devices, d.size_bytes/1099511627776.0 AS tib, d.rotational
ORDER BY osd.id;


// ─── OBJECT SAMPLES ─────────────────────────────────────────────────────────

// Q25. Object sample distribution (how representative is our sample per pool)
MATCH (p:Pool)
OPTIONAL MATCH (p)-[:CONTAINS_OBJECT]->(o:Object)
RETURN p.name, p.objects AS total_in_pool, count(o) AS sampled
ORDER BY total_in_pool DESC;

// Q26. RBD-style objects (rbd_data.<image_id>.*) — group by image_id prefix
MATCH (p:Pool {name:'kubernetes'})-[:CONTAINS_OBJECT]->(o:Object)
WHERE o.name STARTS WITH 'rbd_data.'
WITH split(o.name,'.')[1] AS image_id, count(*) AS objects
RETURN image_id, objects ORDER BY objects DESC;


// ─── WHOLE-GRAPH RENDER (for the FalkorDB browser) ──────────────────────────

// Q27. Cluster overview subgraph: cluster → host → all OSDs → all disks
MATCH p1 = (c:Cluster)-[:HAS_HOST]->(:Host)-[:HAS_DISK]->(:Disk)
MATCH p2 = (:OSD)-[:RUNS_ON]->(:Host)
MATCH p3 = (:OSD)-[:BACKED_BY]->(:Disk)
RETURN p1, p2, p3;

// Q28. Pool-to-disk subgraph for one pool (drops the PG layer for clarity —
//      use Q19/Q20 if you want PGs too)
MATCH p1 = (pool:Pool {name:'cephfs_data'})-[:HAS_PG]->(:PG)-[:MAPPED_TO]->(:OSD)-[:BACKED_BY]->(:Disk)
MATCH p2 = (:Volume)-[:USES_DATA_POOL]->(pool)
RETURN p1, p2 LIMIT 50;
