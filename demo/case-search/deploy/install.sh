#!/usr/bin/env bash
set -euo pipefail

repo=/opt/capone-demo
deploy="$repo/demo/case-search/deploy"
test -d "$deploy"
test -x "$repo/.venv/bin/python"
test -r "$repo/indextables.jar"
test -r /etc/capone-demo.env
if ! id capone-demo >/dev/null 2>&1; then
    useradd --system --no-create-home --home-dir /var/lib/capone-demo capone-demo
fi
install -d -o capone-demo -g capone-demo -m 0750 /var/lib/capone-demo
chmod 0600 /etc/capone-demo.env
install -m 0644 "$deploy/capone-demo-watch.service" /etc/systemd/system/
systemctl daemon-reload
printf 'Installed only; start with systemctl enable --now capone-demo-watch\n'
