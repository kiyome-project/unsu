# shellcheck shell=sh disable=SC2034 # KNOWN is for the script that reads this
# Sourced by the compat.sh of api, dns and cli, in the root of the repository: the cluster that they ask.
# In: PROJECT, a compose project of its own, as `down -v` removes every volume and network of its project;
# OUT, for the logs; and from the environment
#   SERVERS  unsu (default) or go: the program of the three servers
#   CLIENT   unsu or go: the program of client-1
# go is Consul 2.1.1, by the digest in devenv/compose.yaml. Both of them go would be the recording itself.
# Out: PROFILE; KNOWN, the end of the name of the list of what may differ; SERVER_1 and CLIENT_1, the containers.
SERVERS=${SERVERS:-unsu}
case $SERVERS-${CLIENT:-} in
    unsu-) PROFILE=compat KNOWN= ;; # the servers are asked
    unsu-go) PROFILE=compat KNOWN=-go-client ;;
    unsu-unsu) PROFILE=compat-client KNOWN=-client ;;
    go-unsu) PROFILE=compat-go-servers KNOWN=-go-servers ;;
    *)
        echo "compat.sh: SERVERS is unsu or go, CLIENT is unsu or go, and one of them is unsu" >&2
        exit 2
        ;;
esac
SERVER_1=${PROJECT}_compat-server-1_1
[ "$SERVERS" = unsu ] || SERVER_1=${PROJECT}_compat-go-server-1_1
CLIENT_1=${PROJECT}_compat-client_1
[ "$PROFILE" = compat ] || CLIENT_1=${PROJECT}_compat-client-unsu_1

# Runs a command in the container of server-1, whose localhost:8500 is its API.
on_server() { podman exec -i "$SERVER_1" "$@"; }
down() { ./dev compose -p "$PROJECT" --profile "$PROFILE" down -v >/dev/null 2>&1 || true; }
# The logs of the agents into $1. Those of unsu are files, as stdout of the container is not.
keep_agent_logs() {
    mkdir -p "$1"
    for i in 1 2 3; do
        if [ "$SERVERS" = go ]; then
            podman logs "${PROJECT}_compat-go-server-${i}_1" >"$1/server-$i" 2>&1
        else
            cp "$OUT/server-$i/log" "$1/server-$i"
        fi
    done
    podman logs "$CLIENT_1" >"$1/client-1" 2>&1
    [ "$PROFILE" = compat ] || cp "$OUT/client-1/log" "$1/client-1"
}
# Else `down` would take away the cluster of another run.
[ -z "$(podman ps -q --filter "name=^${PROJECT}_")" ] || {
    echo "compat.sh: containers of $PROJECT are running: another run, or \`./dev compose -p $PROJECT --profile $PROFILE down -v\`" >&2
    exit 1
}
trap down EXIT
trap 'exit 130' INT TERM
