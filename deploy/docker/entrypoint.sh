#!/bin/sh
set -eu

case "${1:-}" in
    /usr/local/bin/nodus_server|nodus_server)
        shift
        set -- /usr/local/bin/nodus_server "$@"
        if [ "$(id -u)" = "0" ]; then
            gosu nodus /usr/local/bin/nodus-check-reader "$1"
        else
            /usr/local/bin/nodus-check-reader "$1"
        fi
        ;;
esac

if [ "$(id -u)" = "0" ]; then
    mkdir -p /var/lib/nodus/data /var/lib/nodus/backups /var/log/nodus
    chown -R nodus:nodus /var/lib/nodus /var/log/nodus
    exec gosu nodus "$@"
fi

exec "$@"
