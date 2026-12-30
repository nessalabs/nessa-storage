set positional-arguments

[script]
test suite="unit":
    case "$1" in
        plan) spec-test list-specs ;;
        unit) cargo test --workspace --locked ;;
        spec|ci|swift|integration|projects|coordinated|providers|fuse-profile|all) {{ quote(just_executable()) }} "_$1" ;;
        *) printf '%s\n' 'Usage: just test [plan|unit|spec|ci|swift|integration|projects|coordinated|providers|fuse-profile|all]' >&2; exit 2 ;;
    esac

[script]
bench suite="projects":
    case "$1" in
        projects) ./scripts/project-bench.sh ;;
        scale) ./scripts/project-scale.sh ;;
        coordinated) ./scripts/coordinated.sh bench ;;
        *) printf '%s\n' 'Usage: just bench [projects|scale|coordinated]' >&2; exit 2 ;;
    esac

profile-fuse:
    @python3 -B scripts/fuse_profile.py

up:
    ./scripts/floci.sh up

down:
    ./scripts/floci.sh down

_spec:
    ./scripts/spec-evidence.sh

_offline: _spec
    cargo test --workspace --locked --doc

_lint:
    python3 scripts/check-architecture.py
    cargo fmt --all --check
    cargo clippy --workspace --all-targets --locked -- -D warnings

_ci: _lint _offline _fuse-profile

_fuse-profile:
    python3 -B -m unittest discover -s scripts -p test_fuse_profile.py

_swift:
    python3 scripts/check-swift-architecture.py
    swift test --package-path apps/macos

_projects:
    ./scripts/project-smoke.sh

_providers:
    cargo test --locked -p nessa-storage-s3 --test providers live_scratch_bucket -- --ignored --exact --nocapture

_coordinated:
    ./scripts/coordinated.sh test

_integration: && _projects _coordinated
    @test "{{ os() }}" = linux || { printf '%s\n' 'Integration tests require Linux with FUSE.' >&2; exit 1; }
    cargo test --locked -p nessa-storage-mount linux_kernel_ -- --ignored
    ./scripts/floci.sh test
    ./scripts/floci-media-smoke.sh

_all: _ci _integration

[script]
eval namespace *args:
    case "$1" in
        fskit) shift; exec python3 -B evals/fskit/evaluate.py "$@" ;;
        *) printf '%s\n' 'Usage: just eval fskit [all|reads|retry|volume|scale|trace|recovery|accounting|portable|jitter|ingest|regional|replay|profile]' >&2; exit 2 ;;
    esac

ingest namespace source receipt output:
    @test {{quote(namespace)}} = fskit || { echo 'Usage: just ingest fskit SOURCE RECEIPT OUTPUT' >&2; exit 2; }
    @python3 -B evals/fskit/ingest.py --source {{quote(source)}} --receipt {{quote(receipt)}} --output {{quote(output)}}
