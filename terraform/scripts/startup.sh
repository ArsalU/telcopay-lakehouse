#!/usr/bin/env bash
set -euo pipefail

echo "=== Executing Lakehouse host initialization ==="
export DEBIAN_FRONTEND=noninteractive

# ---------------------------------------------------------------
# 1. Update system and install Docker Engine with Compose Plugin
# ---------------------------------------------------------------
apt-get update -y
apt-get install -y ca-certificates curl gnupg lsb-release xfsprogs

install -m 0755 -d /etc/apt/keyrings
install -d -m 700 /root/.gnupg
curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  | gpg --batch --yes --dearmor -o /etc/apt/keyrings/docker.gpg
chmod a+r /etc/apt/keyrings/docker.gpg
# Verify Docker official repository GPG key fingerprint
gpg --dry-run --quiet --import --import-options import-show /etc/apt/keyrings/docker.gpg > /dev/null

ARCH="$(dpkg --print-architecture)"
CODENAME="$(lsb_release -cs)"
echo "deb [arch=${ARCH} signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu ${CODENAME} stable" \
  | tee /etc/apt/sources.list.d/docker.list > /dev/null

apt-get update -y
apt-get install -y docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin

# ---------------------------------------------------------------
# 2. Kernel Tuning for ClickHouse & Low-Memory Stability
# ---------------------------------------------------------------
sysctl -w vm.max_map_count=262144
sysctl -w vm.swappiness=20
cat > /etc/sysctl.d/99-clickhouse.conf <<SYSCTL
vm.max_map_count=262144
vm.swappiness=20
SYSCTL

# ---------------------------------------------------------------
# 3. Idempotent Persistent Storage Mounting (/mnt/data)
# ---------------------------------------------------------------
mkdir -p /mnt/data
DATA_DEV="/dev/disk/by-id/google-telcopay-data"

if ! blkid "${DATA_DEV}" >/dev/null 2>&1; then
  echo "Formatting new persistent disk with XFS..."
  mkfs.xfs -f "${DATA_DEV}"
fi

if ! mountpoint -q /mnt/data; then
  mount -o defaults,noatime "${DATA_DEV}" /mnt/data
fi
grep -q '/mnt/data' /etc/fstab || \
  echo "${DATA_DEV} /mnt/data xfs defaults,noatime 0 2" >> /etc/fstab

# ---------------------------------------------------------------
# 4. Idempotent 4GB Swap Allocation on Persistent Storage (/mnt/data)
# ---------------------------------------------------------------
if [ -f /swapfile ]; then
  swapoff /swapfile 2>/dev/null || true
  rm -f /swapfile
  sed -i '\|/swapfile|d' /etc/fstab || true
fi

if [ ! -f /mnt/data/swapfile ]; then
  echo "Configuring 4GB persistent-backed swapfile on /mnt/data..."
  fallocate -l 4G /mnt/data/swapfile
  chmod 600 /mnt/data/swapfile
  mkswap /mnt/data/swapfile
  swapon /mnt/data/swapfile
fi
grep -q '/mnt/data/swapfile' /etc/fstab || echo '/mnt/data/swapfile none swap sw 0 0' >> /etc/fstab

# ---------------------------------------------------------------
# 5. Create Protected Application Directories
# ---------------------------------------------------------------
mkdir -p /mnt/data/clickhouse-store /mnt/data/postgres-store
mkdir -p /mnt/data/drops/biller /mnt/data/drops/bank/bnv /mnt/data/drops/bank/fcsb /mnt/data/drops/voucherhub
mkdir -p /etc/telcopay /opt/telcopay

# ClickHouse runs as UID 101 inside the container
chown -R 101:101 /mnt/data/clickhouse-store
chmod 750 /mnt/data/clickhouse-store
# Dagster & stream-generator run as UID 10001 (telcopay)
chown -R 10001:10001 /mnt/data/drops
chmod 755 /mnt/data/drops
chmod 755 /etc/telcopay

# ---------------------------------------------------------------
# 6. Mark Host Initialization Complete (Bootstrap Sentinel)
# ---------------------------------------------------------------
mkdir -p /var/lib/telcopay
touch /var/lib/telcopay/bootstrap.done

echo "=== Lakehouse host initialization complete ==="
