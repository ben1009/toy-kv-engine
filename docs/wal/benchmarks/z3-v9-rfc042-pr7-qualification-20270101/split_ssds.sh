#!/usr/bin/env bash
set -euo pipefail

# Verify both bundled Local NVMe SSDs by trusted Google Local SSD by-id symlinks
# before stopping any RAID array or running any destructive formatting.
sudo -n bash -s <<'EOF'
set -euo pipefail

by_id_0="/dev/disk/by-id/google-local-nvme-ssd-0"
by_id_1="/dev/disk/by-id/google-local-nvme-ssd-1"

for link in "$by_id_0" "$by_id_1"; do
  if [[ ! -L "$link" ]]; then
    echo "ERROR: expected Local SSD by-id symlink missing: $link" >&2
    exit 1
  fi
done

dev0="$(readlink -f "$by_id_0")"
dev1="$(readlink -f "$by_id_1")"

if [[ ! -b "$dev0" || ! -b "$dev1" ]]; then
  echo "ERROR: resolved Local SSD paths are not block devices: $dev0 $dev1" >&2
  exit 1
fi
if [[ "$dev0" == "$dev1" ]]; then
  echo "ERROR: Local SSD symlinks resolve to the same device: $dev0" >&2
  exit 1
fi

# Resolve root disk parent device so we never touch the boot disk.
root_src=$(findmnt -no SOURCE /)
root_name=$(basename "$(readlink -f "$root_src")")
root_pk=$(lsblk -no PKNAME "/dev/${root_name}" 2>/dev/null || true)
root_disk="/dev/${root_pk:-$root_name}"

for dev in "$dev0" "$dev1"; do
  if [[ "$dev" == "$root_disk" ]]; then
    echo "ERROR: Local SSD resolved to root disk $root_disk" >&2
    exit 1
  fi
done

if mountpoint -q /mnt/test-ssd; then
  umount /mnt/test-ssd
fi
if test -e /dev/md/test-ssd; then
  mdadm --stop /dev/md/test-ssd
fi

for dev in "$dev0" "$dev1"; do
  if findmnt -no TARGET "$dev" >/dev/null 2>&1; then
    echo "ERROR: device $dev is still mounted" >&2
    exit 1
  fi
done

for dev in "$dev0" "$dev1"; do
  mdadm --zero-superblock "$dev" 2>/dev/null || true
  wipefs -a "$dev"
  mkfs.ext4 -F -m 0 -E lazy_itable_init=0,lazy_journal_init=0 "$dev"
done

mkdir -p /mnt/ssd0 /mnt/ssd1
mount -o rw,noatime "$dev0" /mnt/ssd0
mount -o rw,noatime "$dev1" /mnt/ssd1
mkdir -p /mnt/ssd0/work /mnt/ssd1/work
chown -R tester:tester /mnt/ssd0 /mnt/ssd1

findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd0
findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd1
python3 -c 'import os; s0=os.stat("/mnt/ssd0").st_dev; s1=os.stat("/mnt/ssd1").st_dev; assert s0!=s1, (s0,s1); print("st_dev:", s0, s1)'
EOF
