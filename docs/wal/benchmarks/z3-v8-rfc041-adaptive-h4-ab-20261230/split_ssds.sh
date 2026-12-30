#!/usr/bin/env bash
set -euo pipefail
sudo -n bash -s <<'INNER'
set -euo pipefail
test -s /mnt/test-ssd/environment.txt
mapfile -t DEVS < <(awk -F= '/^local_ssd_devices=/{for (i=1;i<=NF;i++) if (i>1) print $i}' /mnt/test-ssd/environment.txt | tr ' ' '\n' | awk 'NF')
if [ "${#DEVS[@]}" -ne 2 ]; then
  echo "Expected 2 local SSD devices, got: ${DEVS[*]}" >&2
  exit 1
fi
if mountpoint -q /mnt/test-ssd; then
  umount /mnt/test-ssd
fi
if test -e /dev/md/test-ssd; then
  mdadm --stop /dev/md/test-ssd
fi
for dev in "${DEVS[@]}"; do
  if findmnt -no TARGET "$dev" >/dev/null 2>&1; then
    echo "Refusing to format mounted device $dev" >&2
    exit 1
  fi
  mdadm --zero-superblock "$dev" 2>/dev/null || true
  wipefs -a "$dev"
  mkfs.ext4 -F "$dev"
done
mkdir -p /mnt/ssd0 /mnt/ssd1
mount -o rw,noatime "${DEVS[0]}" /mnt/ssd0
mount -o rw,noatime "${DEVS[1]}" /mnt/ssd1
mkdir -p /mnt/ssd0/work /mnt/ssd1/work
chown -R tester:tester /mnt/ssd0 /mnt/ssd1
findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd0
findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd1
python3 -c 'import os; s0=os.stat("/mnt/ssd0").st_dev; s1=os.stat("/mnt/ssd1").st_dev; assert s0!=s1; print("st_dev:", s0, s1)'
INNER
