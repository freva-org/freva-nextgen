# freva-nextgen development.
#
#   just setup               certs, the dev image and the git hooks
#   just dev                 the services plus freva-rest on :7777 and the
#                            data-loader, reloading on edits (Ctrl-C stops them)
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
#   PY=3.11 just test client        another Python version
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
export DEPS_HASH := `cat freva-rest/pyproject.toml freva-client/pyproject.toml freva-data-portal-worker/pyproject.toml dev-env/Containerfile | sha256sum | cut -c1-12`
versions := "3.10 3.11 3.12 3.13"
dc := compose + " -f dev-env/docker-compose.yaml"
engine := if compose =~ "podman" { "podman" } else { "docker" }

# Files the container writes into the checkout (coverage, reports, docs)
# should belong to you. Rootless podman maps container root to you anyway;
# docker needs to be told. DEV_AS_USER=0 turns it off (rootless docker).
as_user := env("DEV_AS_USER", if compose =~ "podman" { "0" } else { "1" })
run := dc + " run --rm" + if as_user == "1" { " --user " + `id -u` + ":" + `id -g` } else { "" }

[private]
default:
    @just --justfile {{ justfile() }} --list
    @echo
    @echo "  freva-rest  http://localhost:7777/api/freva-nextgen/help  (just dev)"
    @echo "  keycloak    http://localhost:8080  (admin: keycloak / secret, you: ${USER:-$(id -un)} / secret)"
    @echo "  python      {{ PY }}  (PY=3.11 just ...)"

# --- setup ------------------------------------------------------------------

# Get going: certs for the TLS redis, the dev image and the git hooks
[group('setup')]
setup: build certs hooks

# Create self-signed certs for the TLS redis, if there are none yet
[group('setup')]
certs:
    {{ run }} -T tools just certs

# --- the stack --------------------------------------------------------------

# The services plus freva-rest and the data-loader, reloading on edits
[group('stack')]
dev: up
    {{ dc }} --profile dev up rest loader

# Start the backing services (and create your Keycloak user) in the background
[group('stack')]
up: certs
    {{ dc }} up -d

# Stop everything
[group('stack')]
down:
    {{ dc }} --profile dev down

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
test suite="all" *args: up
    {{ run }} dev just test "$@"

# Run a suite on every supported Python version, then list what failed
[group('tests')]
test-all suite="all" *args: up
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

# Build the docs into docs/build/html; the examples run against freva-rest
[group('quality')]
docs: up
    {{ run }} -T dev just docs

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
