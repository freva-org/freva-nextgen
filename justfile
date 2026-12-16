# freva-nextgen development.
#
#   just setup               certs, the dev image and the git hooks
#   just dev                 the services plus freva-rest and the data-loader,
#                            reloading on edits, and jobgate on a one-node
#                            Slurm, all behind :7777 (Ctrl-C stops them)
#   just test [suite] [args] a test suite in a container on Python $PY
#   just check               lint, types, docs and all tests
#
# The git hooks (.pre-commit-config.yaml) run the same recipes: formatting,
# lint, types and spelling on the staged files before a commit, everything
# CI runs before a push. Skip them once with --no-verify.
#
# Everything but `release` runs in containers, one image per Python version
# with the dependencies installed into the image's own Python. The checkout
# is mounted, so edits apply without a rebuild; a change to a pyproject.toml
# or to dev-env/Containerfile gets a fresh image on the next run.
#
#   PY=3.14 just test client        another Python version
#   FREVA_DEV_PORT=8777 just dev    another port for the front door
#   FREVA_DATA_DIR=/data just dev   which host files rest and the loader see
#   just test rest -k flavour       pytest arguments after the suite
#   COMPOSE=podman-compose just dev podman instead of docker
#
# The suites (rest, client, portal, integration) are described in
# dev-env/container.just, which holds the recipes that run inside the
# container; the ones here drive compose from outside.

set shell := ["bash", "-euo", "pipefail", "-c"]
# Pass recipe arguments on as "$@", so quoting survives: just test rest -k "a and b"
set positional-arguments

compose := env("COMPOSE", "docker compose")
export PY := env("PY", "3.13")
export DEPS_HASH := `cat freva-rest/pyproject.toml freva-client/pyproject.toml freva-data-portal-worker/pyproject.toml dev-env/Containerfile dev-env/entrypoint.sh | sha256sum | cut -c1-12`
versions := "3.12 3.13 3.14 3.15"
dc := compose + " -f dev-env/docker-compose.yaml"
engine := if compose =~ "podman" { "podman" } else { "docker" }

# Files the container writes into the checkout (coverage, reports, docs)
# should belong to you. Rootless podman maps container root to you anyway;
# docker needs to be told. DEV_AS_USER=0 turns it off (rootless docker).
as_user := env("DEV_AS_USER", if compose =~ "podman" { "0" } else { "1" })
user_flag := if as_user == "1" { " --user " + `id -u` + ":" + `id -g` } else { "" }

# Your ids and a host directory for the dev containers: the loader of
# `just dev` runs as root, like the real one, and checks read permission as
# $USER with these ids (see dev-env/entrypoint.sh) on the files under
# FREVA_DATA_DIR, which rest and loader see at the same path as you do. Not
# under rootless podman, where container root already is you.
export HOST_UID := if compose =~ "podman" { "" } else { `id -u` }
export HOST_GID := if compose =~ "podman" { "" } else { `id -g` }
export FREVA_DATA_DIR := env("FREVA_DATA_DIR", env("HOME", "/tmp"))
# The front door of `just dev` (compose alone leaves it random): Caddy,
# routing by host name to freva-rest (localhost, rest.localhost), Keycloak
# (keycloak.localhost), jobgate (jobgate.localhost) and the docs
# (docs.localhost); see dev-env/caddy.
export FREVA_DEV_PORT := env("FREVA_DEV_PORT", "7777")
# Where jobgate's jobs write their output, on the host
export FREVA_JOBGATE_OUTPUT := env("FREVA_JOBGATE_OUTPUT", "/tmp/freva-jobgate")
run := dc + " run --rm" + user_flag

# The tests get a stack of their own (compose project freva-nextgen-test),
# so they neither disturb `just dev` nor see its data: a running dev
# data-loader would otherwise take the tests' jobs off the shared redis
# queue. Its host ports are random; the tests reach the services through
# the shared network namespace. It stays up between runs; `just down`
# stops it too.
test_ports := "FREVA_KEYCLOAK_PORT= FREVA_KEYCLOAK_TLS_PORT= FREVA_SOLR_PORT= FREVA_REDIS_PORT= FREVA_MONGO_PORT= FREVA_DEV_PORT="
dc_test := test_ports + " " + compose + " -p freva-nextgen-test -f dev-env/docker-compose.yaml"
run_test := dc_test + " run --rm" + user_flag

[private]
default:
    @just --justfile {{ justfile() }} --list
    @echo
    @echo "  freva-rest  http://localhost:{{ FREVA_DEV_PORT }}/api/freva-nextgen/help  (just dev; also rest.localhost)"
    @echo "  keycloak    http://keycloak.localhost:{{ FREVA_DEV_PORT }}  (admin: keycloak / secret, you: ${USER:-$(id -un)} / secret)"
    @echo "  jobgate     http://jobgate.localhost:{{ FREVA_DEV_PORT }}/api/docs  (just dev; caller token jgc_dev-freva)"
    @echo "  docs        http://docs.localhost:{{ FREVA_DEV_PORT }}  (just dev; live reload)"
    @echo "  tools       freva-client tool register dev-env/tools/hello/freva-tool.toml --host localhost:{{ FREVA_DEV_PORT }}  (just dev; as yourself, an admin)"
    @echo "  python      {{ PY }}  (PY=3.14 just ...)"

# --- setup ------------------------------------------------------------------

# Get going: certs for the TLS redis, the dev image and the git hooks
[group('setup')]
setup: build certs hooks

# Create self-signed certs for the TLS redis, if there are none yet
[group('setup')]
certs:
    {{ run }} -T tools just certs

# --- the stack --------------------------------------------------------------

# The services, freva-rest and the data-loader (reloading on edits), jobgate on Slurm, all behind :7777
[group('stack')]
dev: up jobgate-src
    mkdir -p "$FREVA_JOBGATE_OUTPUT"
    JOBGATE_HASH=$(cat jobgate/pyproject.toml jobgate/dev-env/Containerfile jobgate/dev-env/cluster/setup.sh | sha256sum | cut -c1-12) \
      {{ dc }} --profile dev up caddy rest loader docs jobgate-keycloak jobgate

# Get jobgate next to freva-rest (./jobgate): clone it, or fast-forward a clean main; any other state is yours and left alone
[group('stack')]
jobgate-src:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -e jobgate ]; then
      git clone --quiet "${JOBGATE_REPO:-https://github.com/freva-org/jobgate}" jobgate
      echo "jobgate: cloned into ./jobgate"
      exit 0
    fi
    branch=$(git -C jobgate symbolic-ref --quiet --short HEAD || echo "a detached HEAD")
    if [ "$branch" != main ]; then
      echo "jobgate: on $branch, left as it is"
    elif [ -n "$(git -C jobgate status --porcelain)" ]; then
      echo "jobgate: main has local changes, left as it is"
    elif git -C jobgate pull --quiet --ff-only; then
      echo "jobgate: main is up to date"
    else
      echo "jobgate: main can't be fast-forwarded, left as it is" >&2
    fi

# Start the backing services (and create your Keycloak user) in the background
[group('stack')]
up: certs
    {{ dc }} up -d

# Stop everything, the test stack included
[group('stack')]
down:
    {{ dc }} --profile dev down
    {{ dc_test }} --profile dev down

# Show what is running
[group('stack')]
ps:
    {{ dc }} --profile dev ps

# Follow logs, of everything or of some services: just logs rest solr
[group('stack')]
logs *services:
    {{ dc }} --profile dev logs -f "$@"

# Open a shell in the dev image, with the services on localhost
[group('stack')]
shell: up
    {{ run }} dev bash

# --- tests ------------------------------------------------------------------

# Run a suite on $PY: rest, client, portal, integration or all (default): just test rest -k flavour
[group('tests')]
test suite="all" *args: certs
    {{ dc_test }} up -d
    {{ run_test }} dev just test "$@"

# Run a suite on every supported Python version, then list what failed
[group('tests')]
test-all suite="all" *args: certs
    #!/usr/bin/env bash
    set -uo pipefail
    failed=()
    for v in {{ versions }}; do
      echo "=== Python $v"
      PY=$v {{ just_executable() }} --justfile {{ justfile() }} test "$@" || failed+=("$v")
    done
    if [ ${#failed[@]} -gt 0 ]; then
      echo "failed on Python: ${failed[*]}" >&2
      exit 1
    fi
    echo "passed on Python: {{ versions }}"

# Combine the coverage of the suites that ran into one report (coverage_report/)
[group('tests')]
coverage:
    {{ run }} -T tools just coverage

# --- quality ----------------------------------------------------------------
#
# lint, fmt and spell take file names (the git hooks pass the staged ones);
# without any they check everything.

# Check style, import order, formatting and spelling (ruff, codespell)
[group('quality')]
lint *files:
    {{ run }} -T tools just lint "$@"

# Apply ruff's fixes and formatting
[group('quality')]
fmt *files:
    {{ run }} -T tools just fmt "$@"

# Spell-check the docs
[group('quality')]
spell *files:
    {{ run }} -T tools just spell "$@"

# Static type checking
[group('quality')]
types:
    {{ run }} -T tools just types

# Lint and types in one container start (the pre-push hook)
[group('quality')]
checks:
    {{ run }} -T tools bash -c "just lint && just types"

# Build the docs into site/ (`just dev` serves them live at docs.localhost)
[group('quality')]
docs:
    {{ run }} -T tools just docs

# Lint, types, docs and all tests, as CI runs them
[group('quality')]
check: checks docs test

# Turn on the git hooks (pre-commit and pre-push, see .pre-commit-config.yaml)
[group('setup')]
hooks:
    #!/usr/bin/env bash
    set -euo pipefail
    if ! command -v pre-commit >/dev/null; then
      echo "pre-commit is not installed: pipx install pre-commit, or nix-shell -p pre-commit" >&2
      exit 1
    fi
    pre-commit install

# Turn the git hooks off again
[group('setup')]
hooks-off:
    pre-commit uninstall -t pre-commit -t pre-push

# --- images -----------------------------------------------------------------

# Build the dev image for $PY (happens on first use anyway)
[group('images')]
build:
    {{ dc }} --profile dev build dev

# Rebuild the dev image for $PY from scratch, pulling the base image
[group('images')]
rebuild:
    {{ dc }} --profile dev build --pull --no-cache dev

# Stop everything and remove all dev images, for every Python version
[group('images')]
clean: down
    #!/usr/bin/env bash
    set -euo pipefail
    images=$({{ engine }} images --format '{{{{.Repository}}:{{{{.Tag}}' | grep '^localhost/freva-nextgen-dev:' || true)
    [ -z "$images" ] || {{ engine }} rmi $images
    echo "dev images removed; 'just dev' or 'just test' builds them again."

# --- release ----------------------------------------------------------------

# Tag a release (runs on the host, needs python3 and git)
[group('release')]
release:
    #!/usr/bin/env bash
    set -euo pipefail
    python3 -m pip install git-python requests packaging tomli
    curl -H 'Cache-Control: no-cache' -Ls -o bump.py \
      https://raw.githubusercontent.com/freva-org/freva-admin/main/release.py
    trap 'rm -f bump.py' EXIT
    python3 bump.py tag freva_rest -p freva-rest
