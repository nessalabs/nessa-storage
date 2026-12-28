set positional-arguments

[script]
test suite="unit":
    case "$1" in
        plan) spec-test list-specs ;;
        unit) cargo test --workspace --locked ;;
        spec|ci|swift|integration|projects|all) {{ quote(just_executable()) }} "_$1" ;;
        *) printf '%s\n' 'Usage: just test [plan|unit|spec|ci|swift|integration|projects|all]' >&2; exit 2 ;;
    esac

[script]
bench suite="projects":
    case "$1" in
        projects) ./scripts/project-bench.sh ;;
        scale) ./scripts/project-scale.sh ;;
        *) printf '%s\n' 'Usage: just bench [projects|scale]' >&2; exit 2 ;;
    esac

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

_ci: _lint _offline

_swift:
    python3 scripts/check-swift-architecture.py
    swift test --package-path apps/macos

_projects:
    ./scripts/project-smoke.sh

_integration: && _projects
    @test "{{ os() }}" = linux || { printf '%s\n' 'Integration tests require Linux with FUSE.' >&2; exit 1; }
    cargo test --locked -p nessa-storage-mount linux_kernel_exposes_seekable_read_only_file -- --ignored
    ./scripts/floci.sh test
    ./scripts/floci-media-smoke.sh

_all: _ci _integration
