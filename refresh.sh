#!/usr/bin/env bash
# refresh.sh — re-dump Ceph state into ./data/ and regenerate ingest.redis.
#
# Prereqs: `ceph`, `rados`, `rbd` CLI on the runner (host where the
# mon admin keyring is present). Default on sm3.
#
# Object sampling: up to 100 names per pool (cheap, streaming `rados ls`).

set -euo pipefail
cd "$(dirname "$0")"

mkdir -p data data/object_samples

echo "==> dumping ceph state"
ceph osd pool ls detail -f json > data/pools.json
ceph osd tree              -f json > data/osd_tree.json
ceph osd metadata          -f json > data/osd_metadata.json
ceph pg dump pgs_brief     -f json > data/pg_dump.json 2>/dev/null
ceph osd df                -f json > data/osd_df.json
ceph df detail             -f json > data/df.json
ceph fs ls                 -f json > data/fs.json
ceph fs subvolume ls cephfs -f json > data/cephfs_subvolumes.json 2>/dev/null || echo '[]' > data/cephfs_subvolumes.json

ceph osd lspools | awk '{print $2}' > data/pool_names.txt

echo "==> sampling rbd images"
{
  for pool in rbd-vm kubernetes rbd-ec; do
    echo "=== rbd images in $pool ==="
    rbd ls -p "$pool" --format json 2>/dev/null || echo '[]'
  done
} > data/rbd_images.txt

echo "==> sampling objects (≤100 per pool)"
while read pool; do
  timeout 20 rados -p "$pool" ls 2>/dev/null | head -100 > "data/object_samples/${pool}.txt" || true
done < data/pool_names.txt

echo "==> building ingest.redis"
python3 build_ingest.py --data-dir data --out ingest.redis

echo "==> done. Apply with:"
echo "    kubectl cp ingest.redis falkordb/\$POD:/tmp/ingest.redis"
echo "    kubectl -n falkordb exec \$POD -- sh -c \\"
echo "      'redis-cli -a \$FALKORDB_PASSWORD --no-auth-warning < /tmp/ingest.redis'"
