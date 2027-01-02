#!/usr/bin/env bash
set -euo pipefail

# Verify all 3 bundled Local NVMe SSDs by trusted Google Local SSD by-id symlinks
# before stopping any RAID array or running any destructive formatting.
sudo -n bash -s <<'EOF'
set -euo pipefail
shopt -s nullglob

# Wrap privileged body so the Python wrapper holds the root-owned lock fd across the whole run.
run_split_ssds() {
set -euo pipefail
shopt -s nullglob

by_ids=(
  "/dev/disk/by-id/google-local-nvme-ssd-0"
  "/dev/disk/by-id/google-local-nvme-ssd-1"
  "/dev/disk/by-id/google-local-nvme-ssd-2"
)

devs=()
for link in "${by_ids[@]}"; do
  if [[ ! -L "$link" ]]; then
    echo "ERROR: expected Local SSD by-id symlink missing: $link" >&2
    exit 1
  fi
  dev="$(readlink -f "$link")"
  if [[ ! -b "$dev" ]]; then
    echo "ERROR: resolved Local SSD path is not a block device: $dev" >&2
    exit 1
  fi
  for prev in "${devs[@]}"; do
    if [[ "$dev" == "$prev" ]]; then
      echo "ERROR: Local SSD symlinks resolve to duplicate device: $dev" >&2
      exit 1
    fi
  done
  devs+=("$dev")
done

# Resolve root disk parent device so we never touch the boot disk.
root_src=$(findmnt -no SOURCE /)
root_name=$(basename "$(readlink -f "$root_src")")
root_pk=$(lsblk -no PKNAME "/dev/${root_name}" 2>/dev/null || true)
root_disk="/dev/${root_pk:-$root_name}"

for dev in "${devs[@]}"; do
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
    ok=0
    for dev in "${devs[@]}"; do
      if [[ "$slave_dev" == "$dev" ]]; then
        ok=1
        break
      fi
    done
    if (( ok == 0 )); then
      echo "ERROR: /dev/md/test-ssd ($md_dev) contains unexpected member $slave_dev" >&2
      exit 1
    fi
  done
fi

if mountpoint -q /mnt/test-ssd; then
  mnt_src="$(readlink -f "$(findmnt -no SOURCE /mnt/test-ssd)")"
  ok=0
  for dev in "${devs[@]}"; do
    if [[ "$mnt_src" == "$dev" ]]; then
      ok=1
      break
    fi
  done
  if [[ -n "$md_dev" && "$mnt_src" == "$md_dev" ]]; then
    ok=1
  fi
  if (( ok == 0 )); then
    echo "ERROR: /mnt/test-ssd is mounted from unexpected source $mnt_src" >&2
    exit 1
  fi
  umount /mnt/test-ssd
fi

if [[ -n "$md_dev" ]]; then
  mdadm --stop "$md_dev"
fi

# Verify no SSD nor any child partition/holder is mounted or owned by an active stack.
for dev in "${devs[@]}"; do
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

verify_exclusive_unused() {
  local dev="$1"
  python3 - "$dev" <<'PY'
import errno, json, os, subprocess, sys

dev = sys.argv[1]
if subprocess.run(["findmnt", "-nr", "-o", "TARGET", dev], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
    print(f"ERROR: device {dev} is mounted", file=sys.stderr)
    sys.exit(1)

out = subprocess.check_output(["lsblk", "-J", "-p", "-o", "NAME,KNAME,TYPE,MOUNTPOINT,MOUNTPOINTS", dev], text=True)
data = json.loads(out)

def check_unused(nodes):
    for node in nodes or []:
        name = node.get("name") or ""
        kname = node.get("kname") or name
        mps = [m for m in (node.get("mountpoints") or []) if m]
        if node.get("mountpoint"):
            mps.append(node["mountpoint"])
        if mps:
            print(f"ERROR: device/partition {name} on {dev} is mounted at {sorted(set(mps))}", file=sys.stderr)
            sys.exit(1)
        holders_dir = f"/sys/class/block/{os.path.basename(kname)}/holders"
        if os.path.isdir(holders_dir):
            holders = sorted(os.listdir(holders_dir))
            if holders:
                print(f"ERROR: device/partition {name} on {dev} is held by: {holders}", file=sys.stderr)
                sys.exit(1)
        check_unused(node.get("children"))

check_unused(data.get("blockdevices"))

try:
    fd = os.open(dev, os.O_RDWR | os.O_EXCL | os.O_CLOEXEC)
except OSError as exc:
    if exc.errno == errno.EBUSY:
        print(f"ERROR: device {dev} is busy (O_EXCL failed)", file=sys.stderr)
    else:
        print(f"ERROR: failed exclusive probe on {dev}: {exc}", file=sys.stderr)
    sys.exit(1)
else:
    os.close(fd)
PY
}

for dev in "${devs[@]}"; do
  verify_exclusive_unused "$dev"
  mdadm --zero-superblock "$dev" 2>/dev/null || true
  wipefs -a "$dev"
  verify_exclusive_unused "$dev"
  mkfs.ext4 -F -m 0 -E lazy_itable_init=0,lazy_journal_init=0 "$dev"
done

for idx in 0 1 2; do
  mnt="/mnt/ssd${idx}"
  mkdir -p "$mnt"
  mount -o rw,noatime "${devs[$idx]}" "$mnt"
  mkdir -p "${mnt}/work"
  chown -R tester:tester "$mnt"
  findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS "$mnt"
done

python3 -c 'import os; ds=[os.stat(f"/mnt/ssd{i}").st_dev for i in range(3)]; assert len(set(ds))==3, ds; print("st_dev:", ds)'
}

export -f run_split_ssds
python3 - <<'PY'
import errno, fcntl, grp, os, stat, subprocess, sys

lock_dir = "/run/toykv-bench"
lock_path = os.path.join(lock_dir, "ssd.lock")

if not os.path.isdir("/run"):
    print("ERROR: /run is missing or not a directory", file=sys.stderr)
    sys.exit(1)

try:
    tester_gid = grp.getgrnam("tester").gr_gid
    has_tester = True
except KeyError:
    tester_gid = 0
    has_tester = False

dir_mode = 0o750 if has_tester else 0o700
file_mode = 0o640 if has_tester else 0o600

try:
    os.mkdir(lock_dir, dir_mode)
except FileExistsError:
    pass

dir_st = os.lstat(lock_dir)
if not stat.S_ISDIR(dir_st.st_mode):
    print(f"ERROR: {lock_dir} is not a real directory", file=sys.stderr)
    sys.exit(1)
if dir_st.st_uid != 0:
    print(f"ERROR: {lock_dir} must be owned by root (uid=0), got uid={dir_st.st_uid}", file=sys.stderr)
    sys.exit(1)
if dir_st.st_mode & 0o002:
    print(f"ERROR: {lock_dir} must not be world-writable", file=sys.stderr)
    sys.exit(1)
os.chown(lock_dir, 0, tester_gid)
os.chmod(lock_dir, dir_mode)

fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, file_mode)
try:
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        print(f"ERROR: {lock_path} is not a regular file", file=sys.stderr)
        sys.exit(1)
    if st.st_uid != 0:
        print(f"ERROR: {lock_path} must be owned by root (uid=0), got uid={st.st_uid}", file=sys.stderr)
        sys.exit(1)
    os.fchown(fd, 0, tester_gid)
    os.fchmod(fd, file_mode)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
            print(
                f"ERROR: another split_ssds_3.sh or active benchmark runner holds {lock_path}",
                file=sys.stderr,
            )
            sys.exit(1)
        raise
    rc = subprocess.run(["bash", "-euo", "pipefail", "-c", "run_split_ssds"], pass_fds=(fd,)).returncode
    sys.exit(rc)
finally:
    os.close(fd)
PY
EOF
