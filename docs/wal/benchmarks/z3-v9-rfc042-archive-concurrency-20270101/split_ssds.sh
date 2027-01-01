#!/usr/bin/env bash
set -euo pipefail

# Verify both bundled Local NVMe SSDs by trusted Google Local SSD by-id symlinks
# before stopping any RAID array or running any destructive formatting.
sudo -n bash -s <<'EOF'
set -euo pipefail
shopt -s nullglob

# Serialize concurrent invocations before inspecting, stopping, formatting, or mounting disks.
exec 9>/var/lock/toykv-split-ssds.lock
if ! flock -n 9; then
  echo "ERROR: another split_ssds.sh invocation holds /var/lock/toykv-split-ssds.lock" >&2
  exit 1
fi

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

# Verify /dev/md/test-ssd membership before unmounting /mnt/test-ssd or stopping the array.
md_dev=""
if [[ -e /dev/md/test-ssd ]]; then
  md_dev="$(readlink -f /dev/md/test-ssd)"
  md_name="$(basename "$md_dev")"
  slaves=( "/sys/block/${md_name}/slaves/"* )
  if (( ${#slaves[@]} == 0 )); then
    echo "ERROR: /dev/md/test-ssd ($md_dev) has no member devices to verify" >&2
    exit 1
  fi
  for slave in "${slaves[@]}"; do
    slave_dev="/dev/$(basename "$slave")"
    if [[ "$slave_dev" != "$dev0" && "$slave_dev" != "$dev1" ]]; then
      echo "ERROR: /dev/md/test-ssd ($md_dev) contains unexpected member $slave_dev (expected only $dev0/$dev1)" >&2
      exit 1
    fi
  done
fi

if mountpoint -q /mnt/test-ssd; then
  mnt_src="$(readlink -f "$(findmnt -no SOURCE /mnt/test-ssd)")"
  if [[ "$mnt_src" != "$dev0" && "$mnt_src" != "$dev1" && ( -z "$md_dev" || "$mnt_src" != "$md_dev" ) ]]; then
    echo "ERROR: /mnt/test-ssd is mounted from unexpected source $mnt_src" >&2
    exit 1
  fi
  umount /mnt/test-ssd
fi

if [[ -n "$md_dev" ]]; then
  mdadm --stop "$md_dev"
fi

# Verify neither SSD nor any child partition/holder is mounted or owned by an active stack.
for dev in "$dev0" "$dev1"; do
  dev_name="$(basename "$dev")"
  if findmnt -nr -o TARGET "$dev" >/dev/null 2>&1; then
    echo "ERROR: device $dev is still mounted" >&2
    exit 1
  fi
  holders=( "/sys/block/${dev_name}/holders/"* )
  if (( ${#holders[@]} > 0 )); then
    echo "ERROR: device $dev is still held by: ${holders[*]}" >&2
    exit 1
  fi
  python3 - "$dev" <<'PY'
import json, os, subprocess, sys
dev = sys.argv[1]
out = subprocess.check_output(["lsblk", "-J", "-p", "-o", "NAME,KNAME,TYPE,MOUNTPOINT,MOUNTPOINTS", dev], text=True)
data = json.loads(out)

def check_holders(name, kname):
    kbase = os.path.basename(kname or name)
    holders_dir = f"/sys/class/block/{kbase}/holders"
    if os.path.isdir(holders_dir):
        holders = sorted(os.listdir(holders_dir))
        if holders:
            print(f"ERROR: device/partition {name} on {dev} is still held by: {holders}", file=sys.stderr)
            sys.exit(1)

def walk(nodes, is_root=True):
    for node in nodes or []:
        name = node.get("name") or ""
        kname = node.get("kname") or name
        dtype = node.get("type") or ""
        children = node.get("children") or []
        mps = [m for m in (node.get("mountpoints") or []) if m]
        if node.get("mountpoint"):
            mps.append(node["mountpoint"])
        if mps:
            print(f"ERROR: device/partition {name} on {dev} is still mounted at {sorted(set(mps))}", file=sys.stderr)
            sys.exit(1)
        check_holders(name, kname)
        if is_root and name == dev:
            if dtype != "disk":
                print(f"ERROR: root device {name} has unexpected type={dtype!r} (expected 'disk')", file=sys.stderr)
                sys.exit(1)
        elif dtype == "part":
            if children:
                child_desc = [(c.get("name"), c.get("type")) for c in children]
                print(f"ERROR: partition {name} on {dev} has active stacked children: {child_desc}", file=sys.stderr)
                sys.exit(1)
        else:
            print(f"ERROR: device {dev} has unsupported/active child {name} (type={dtype!r})", file=sys.stderr)
            sys.exit(1)
        walk(children, is_root=False)

walk(data.get("blockdevices"), is_root=True)
PY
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
