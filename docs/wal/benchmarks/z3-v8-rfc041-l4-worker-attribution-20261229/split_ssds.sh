#!/usr/bin/env bash
set -euo pipefail
sudo -n bash -s <<'EOF'
set -euo pipefail
if mountpoint -q /mnt/test-ssd; then
  umount /mnt/test-ssd
fi
if test -e /dev/md/test-ssd; then
  mdadm --stop /dev/md/test-ssd
fi
for dev in /dev/nvme1n1 /dev/nvme2n1; do
  mdadm --zero-superblock "$dev" 2>/dev/null || true
  wipefs -a "$dev"
  mkfs.ext4 -F "$dev"
done
mkdir -p /mnt/ssd0 /mnt/ssd1
mount -o rw,noatime /dev/nvme1n1 /mnt/ssd0
mount -o rw,noatime /dev/nvme2n1 /mnt/ssd1
mkdir -p /mnt/ssd0/work /mnt/ssd1/work
chown -R tester:tester /mnt/ssd0 /mnt/ssd1
findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd0
findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS /mnt/ssd1
python3 -c 'import os; s0=os.stat("/mnt/ssd0").st_dev; s1=os.stat("/mnt/ssd1").st_dev; assert s0!=s1; print("st_dev:", s0, s1)'
EOF
