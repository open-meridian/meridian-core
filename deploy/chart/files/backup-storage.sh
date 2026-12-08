#!/bin/sh
# Each edge plugin's storage (decisions/028), read for a backup as its plugins
# write it: as user and group pluginStorage.fsGroup (65532), the user the
# first-party images and the SDK's templates run as, in the backup's pod
# ahead of its own container (templates/backup.yaml). The backup runs as the
# conductor's user and holds no mount of it.
#
# `meridian backup` lists the claims, which this pod, holding no RBAC, cannot,
# mounts each read-only at /in/storage/<claim> on this container, and names
# them in MERIDIAN_BACKUP_STORAGE and describes them in
# MERIDIAN_BACKUP_STORAGE_CLAIMS. Each is written as one tar into
# /work/storage-read, with the names and the description, for the backup to
# seal. A run the schedule starts has none.
#
# Never prints a value: only names, owners and modes.
set -eu

say() { echo "backup: $*"; }
fail() { echo "backup: FAILED: $*" >&2; exit 1; }

read_dir=/work/storage-read
# Its group's: the backup's user reads and removes what is written here.
umask 007
rm -rf "$read_dir"
mkdir -p "$read_dir"

# A file or directory this user can't read, by its path in the claim, owner,
# group and mode: the first three.
unreadable() {
	find "$1" 2>/dev/null | while IFS= read -r path; do
		if [ -d "$path" ]; then [ -r "$path" ] && [ -x "$path" ] && continue
		else [ -r "$path" ] && continue
		fi
		echo "${path#"$1"/} ($(stat -c 'owner %u, group %g, mode %a' "$path"))"
	done | head -n 3 | paste -sd ';' -
}

held=""
for claim in ${MERIDIAN_BACKUP_STORAGE:-}; do
	from="/in/storage/$claim"
	[ -d "$from" ] || fail "the plugin storage $claim is not mounted at $from"
	# Read while its plugin runs: a file written meanwhile is taken as it
	# stood (tar's exit 1), which is said; anything worse stops the backup.
	if tar -C "$from" --numeric-owner -cf "$read_dir/$claim.tar" .; then
		:
	else
		read_status=$?
		[ "$read_status" -eq 1 ] || fail "the plugin storage $claim could not be read as user $(id -u), group $(id -g): $(unreadable "$from" | grep . || echo "see tar's message above")"
		say "the plugin storage $claim changed while it was read; each file is as it stood when read"
	fi
	held="$held $claim"
done
printf '%s\n' "$held" >"$read_dir/names"
printf '%s\n' "${MERIDIAN_BACKUP_STORAGE_CLAIMS:-[]}" >"$read_dir/claims.json"
[ -z "$held" ] || say "plugin storage read:$held"
