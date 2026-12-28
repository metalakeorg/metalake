#!/bin/bash
set -euxo pipefail

shutdown -h +${max_lifetime_minutes}

disk=$(lsblk -dpno NAME,MODEL | awk '/Instance Storage/ {print $1; exit}')
if [[ -n "$disk" ]]; then
  mkfs.xfs -f "$disk"
  mkdir -p /mnt/nvme
  mount -o noatime "$disk" /mnt/nvme
fi

dnf install -y docker git
systemctl enable --now docker

touch /var/lib/cloud/instance/engine-ready
