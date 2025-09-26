#!/usr/bin/env bash
set -euo pipefail

echo "=== Killing Go + tmux on $(hostname -f 2>/dev/null || hostname) ==="

# ---- Kill all tmux servers (any socket) ----
for sock in /tmp/tmux*.sock /tmp/*tmux*.sock; do
  if [[ -S "$sock" ]]; then
    echo "Killing tmux server at socket: $sock"
    sudo tmux -S "$sock" kill-server 2>/dev/null || true
  fi
done
# Also try default socket just in case
sudo tmux kill-server 2>/dev/null || true
# If anything is still around, nuke tmux processes
sudo pkill -x tmux 2>/dev/null || true

# ---- Kill Go tool / 'go run' invocations ----
sudo pkill -f "go run" 2>/dev/null || true
sudo pkill -x go 2>/dev/null || true

# ---- Optional: free introducer port if something still holds it ----
if command -v lsof >/dev/null 2>&1; then
  if pids="$(sudo lsof -t -i :6000 2>/dev/null)"; then
    if [[ -n "$pids" ]]; then
      echo "Killing processes holding port 6000: $pids"
      sudo kill -9 $pids 2>/dev/null || true
    fi
  fi
fi

echo "Remaining matching processes (should be empty):"
ps -eo pid,comm,args | egrep -i '(^|\s)(tmux|go)\b' || true
echo "=== Done ==="
