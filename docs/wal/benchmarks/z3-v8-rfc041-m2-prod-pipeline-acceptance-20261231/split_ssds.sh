#!/usr/bin/env bash
set -euo pipefail

# Discover the two bundled Local NVMe SSDs dynamically (excluding the root/boot disk),
# unmount /mnt/test-ssd and stop any RAID array if present, format each SSD independently
# as ext4, and mount them at /mnt/ssd0 and /mnt/ssd1 with rw,noatime.
sudo -n bash -s <<'EOF'
set -euo pipefail

if mountpoint -q /mnt/test-ssd; then
  umount /mnt/test-ssd
fi
if test -e /dev/md/test-ssd; then
  mdadm --stop /dev/md/test-ssd
fi

# Resolve root disk parent device so we never touch the boot disk.
root_src=$(findmnt -no SOURCE /)
root_name=$(basename "$(readlink -f "$root_src")")
root_pk=$(lsblk -no PKNAME "/dev/${root_name}" 2>/dev/null || true)
root_disk="${root_pk:-$root_name}"

mapfile -t nvme_devs < <(
  lsblk -dn -o NAME,TYPE | awk '$2 == "disk" && $1 ~ /^nvme[0-9]+n[0-9]+$/ {print $1}' | sort -V
)

local_ssds=()
for name in "${nvme_devs[@]}"; do
  if [[ "$name" == "$root_disk" ]]; then
    continue
  fi
  local_ssds+=("/dev/${name}")
done

if [[ "${#local_ssds[@]}" -ne 2 ]]; then
  echo "ERROR: expected exactly 2 non-root NVMe Local SSDs, found ${#local_ssds[@]}: ${local_ssds[*]:-none}" >&2
  exit 1
fi

for dev in "${local_ssds[@]}"; do
  if findmnt -no TARGET "$dev" >/dev/null 2>&1; then
    echo "ERROR: device $dev is still mounted" >&2
    exit 1
  fi
  mdadm --zero-superblock "$dev" 2>/dev/null || true
  wipefs -a "$dev"
  mkfs.ext4 -F "$dev"
done

mkdir -p /mnt/ssd0 /mnt/ssd1
mount -o rw,noatime "${local_ssds[0]}" /mnt/ssd0
mount -o rw,noatime "${local_ssds[1]}" /mnt/ssd1
mkdir -p /mnt/ssd0/work /mnt/ssd1/work
chown -R tester:tester /mnt/ssd0 /mnt/ssd1

findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd0
findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd1
python3 -c 'import os; s0=os.stat("/mnt/ssd0").st_dev; s1=os.stat("/mnt/ssd1").st_dev; assert s0!=s1, (s0,s1); print("st_dev:", s0, s1)'
EOF
