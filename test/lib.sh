# Shared by integration.sh and served.sh.

# The process and everything under it, children first. `npx` starts the Restate
# server two processes down, and killing `npx` alone leaves the server running.
tree() {
    local child
    for child in $(pgrep -P "$1"); do tree "$child"; done
    echo "$1"
}

# stop_tree <pid>...: stops each process and its children; skips empty ones.
stop_tree() {
    local pid
    for pid in "$@"; do
        [ -n "$pid" ] || continue
        # shellcheck disable=SC2046
        kill $(tree "$pid") 2>/dev/null || true
    done
}

# need_free <port>...: a server left on a port would answer for the new one.
need_free() {
    local port
    for port in "$@"; do
        if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
            echo "FAIL: port $port is already in use" >&2
            exit 1
        fi
    done
}
