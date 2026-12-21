# Shared by run.sh, switch.sh and perf.sh: builds the Go WAL harness from a
# clone ($clone) and fanwal-bench, into $work/walgo and $bench. Sourced, not
# run; the caller sets `clone` and `work`.

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../.." && pwd)

# The import path of the package in the clone's directory $1.
import_path() {
    local dir=$1 root=$1
    while [[ ! -f $root/go.mod ]]; do root=$(dirname "$root"); done
    local module
    module=$(awk '$1 == "module" { print $2; exit }' "$root/go.mod")
    echo "$module${dir#"$root"}"
}

build_tools() {
    local wal_dir proto_dir go_version use_lines uses
    wal_dir=$(dirname "$(find "$clone" -path '*/dataserver/wal/wal_impl.go' -print -quit)")
    proto_dir=$(dirname "$(grep -rl --include='*.pb.go' '^type LogEntry struct' "$clone" | head -n 1)")
    [[ -d $wal_dir && -d $proto_dir ]] || { echo "no Go WAL found in $clone" >&2; exit 1; }

    echo "== building the Go harness against $clone"
    mkdir -p "$work/go"
    sed -e "s#@WAL@#$(import_path "$wal_dir")#" -e "s#@PROTO@#$(import_path "$proto_dir")#" \
        "$here/go/main.go.in" > "$work/go/main.go"
    go_version=$(awk '$1 == "go" { print $2; exit }' "$clone/go.work")
    printf 'module walgo\n\ngo %s\n' "$go_version" > "$work/go/go.mod"
    use_lines='/^use [(]/ { inside = 1; next } inside && /^[)]/ { inside = 0 } inside { print $1 }'
    uses=$(awk "$use_lines" "$clone/go.work")
    local modules=()
    for use in $uses; do modules+=("$clone/$use"); done
    (cd "$work/go" && go work init . "${modules[@]}" && go build -o "$work/walgo" .)

    echo "== building fanwal-bench"
    cargo build --quiet --release -p fanwal-bench --manifest-path "$repo/Cargo.toml"
    bench=$repo/target/release/fanwal-bench
}
