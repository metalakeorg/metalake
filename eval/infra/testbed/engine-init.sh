#!/bin/bash
# The engine host's first boot: a lifetime limit, the instance's NVMe disk mounted as the harness's work directory,
# Docker and git. Then a marker the session waits for.
set -euxo pipefail

# Whatever the session does, the host powers off, and so terminates, after its lifetime.
shutdown -h +${max_lifetime_minutes}

# The instance store (i3's NVMe SSD), not the root volume: the generator writes the files there before uploading them.
disk=$(lsblk -dpno NAME,MODEL | awk '/Instance Storage/ {print $1; exit}')
if [[ -n "$disk" ]]; then
  mkfs.xfs -f "$disk"
  mkdir -p /mnt/nvme
  mount -o noatime "$disk" /mnt/nvme
fi

dnf install -y docker git
systemctl enable --now docker

touch /var/lib/cloud/instance/engine-ready
