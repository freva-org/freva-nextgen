# Recipes that run INSIDE the dev container.
#
# The dev image sets JUST_JUSTFILE to this file and JUST_WORKING_DIRECTORY
# to the mounted checkout, so plain `just <recipe>` works in it. CI runs the
# same recipes straight on the runner, after installing the packages:
#
#   just -f dev-env/container.just -d . test client
#
# The host-side counterpart is the justfile in the repository root.

set shell := ["bash", "-euo", "pipefail", "-c"]
set positional-arguments

discovery := env("API_OIDC_DISCOVERY_URL", "http://localhost:8080/realms/freva/.well-known/openid-configuration")
fail_under := "98.5"

[private]
default:
    @just --justfile {{ justfile() }} --working-directory "$PWD" --list

# --- services ---------------------------------------------------------------

# freva-rest on :7777 (REST_PORT; `just dev` puts it behind Caddy on 7776) with mock data, reloading on edits
[group('services')]
rest: wait-oidc
    exec python -m freva_rest.cli --port "${REST_PORT:-7777}" --dev --debug

# data-loader worker, restarting on edits
[group('services')]
loader:
    python dev-env/config/dev-utils.py redis-config /tmp/data-portal-cluster-config.json \
      --user "${API_REDIS_USER:-redis}" --passwd "${API_REDIS_PASSWORD:-secret}" \
      --cert-file dev-env/config/certs/client-cert.pem \
      --key-file dev-env/config/certs/client-key.pem
    exec python -m data_portal_worker --dev -vvvvv -c /tmp/data-portal-cluster-config.json

# Wait until Keycloak serves the freva realm
[group('services')]
wait-oidc timeout="300":
    python dev-env/config/dev-utils.py oidc "{{ discovery }}" --timeout "$1" --time-increment 3

# Self-signed certs for the TLS redis, if there are none yet
[group('services')]
certs:
    [ -f dev-env/config/certs/client-cert.pem ] || python dev-env/config/dev-utils.py gen-certs

# --- tests ------------------------------------------------------------------
#
# Four suites, each with its own coverage data file, .coverage-<suite> (not
# .coverage.<suite>: a plain `pytest --cov` run would swallow those when it
# combines its own data):
#
#   rest         freva-rest/tests              needs the services
#   client       freva-client/tests            no services
#   portal       freva-data-portal-worker/tests  needs redis
#   integration  tests/integration             client against a live
#                                              freva-rest, needs the services
#
# One suite alone covers only part of its package (the client is mostly
# exercised by the integration suite), so the suites don't check coverage;
# `just coverage` combines whatever suites ran and checks the total.

# Run a suite (tool, rest, client, portal, integration, all) with coverage; more args go to pytest
[group('tests')]
test suite="all" *args:
    #!/usr/bin/env bash
    set -euo pipefail
    suite=${1:-all}; shift || true
    case "$suite" in
      all)
        # Every suite runs even if one fails, then the combined coverage.
        failed=()
        for s in tool client portal rest integration; do
          just --justfile {{ justfile() }} --working-directory "$PWD" test "$s" "$@" || failed+=("$s")
        done
        just --justfile {{ justfile() }} --working-directory "$PWD" coverage || failed+=(coverage)
        if [ ${#failed[@]} -gt 0 ]; then
          echo "failed: ${failed[*]}" >&2
          exit 1
        fi
        exit 0 ;;
      tool)        paths=(freva-tool/tests); cov=(--cov=freva-tool) ;;
      rest)        paths=(freva-rest/tests); cov=(--cov=freva-rest) ;;
      client)      paths=(freva-client/tests); cov=(--cov=freva-client) ;;
      portal)      paths=(freva-data-portal-worker/tests); cov=(--cov=freva-data-portal-worker) ;;
      integration) paths=(tests/integration)
                   cov=(--cov=freva-rest --cov=freva-client --cov=freva-tool --cov=freva-data-portal-worker) ;;
      *) echo "unknown suite '$suite': pick tool, rest, client, portal, integration or all" >&2; exit 2 ;;
    esac
    case "$suite" in rest|integration) just --justfile {{ justfile() }} --working-directory "$PWD" wait-oidc ;; esac
    COVERAGE_FILE=".coverage-$suite" python -m pytest "${paths[@]}" "${cov[@]}" \
      --cov-report= --cov-report="xml:coverage-$suite.xml" --cov-fail-under=0 \
      --junitxml="report-$suite.xml" "$@"

# Combine the coverage of the suites that ran into one report
[group('tests')]
coverage:
    python -m coverage combine --keep .coverage-*
    python -m coverage xml -o coverage.xml
    python -m coverage html -d coverage_report
    python -m coverage report --fail-under={{ fail_under }} --precision=2

# --- quality ----------------------------------------------------------------
#
# lint, fmt and spell take file names, so the git hooks can check only the
# staged files; without any they check everything. The rules are in
# [tool.ruff] in pyproject.toml.

src := "freva-rest/src freva-client/src freva-tool/src freva-data-portal-worker/src"
spell_ignore := "-L zar -L Callendar -L Reay -L Wirth -L Yau"
# Written by dev-env/docs.py, not by us
spell_skip := "--skip=docs/reference,docs/snippets,docs/assets"

# Check style, import order, formatting and spelling: just lint [files]
[group('quality')]
lint *files:
    #!/usr/bin/env bash
    set -euo pipefail
    files=("$@"); [ ${#files[@]} -gt 0 ] || files=({{ src }})
    python -m ruff check "${files[@]}"
    python -m ruff format --check "${files[@]}"
    python -m codespell_lib --quiet-level=2 {{ spell_ignore }} "${files[@]}"

# Apply ruff's fixes and formatting: just fmt [files]
[group('quality')]
fmt *files:
    #!/usr/bin/env bash
    set -euo pipefail
    files=("$@"); [ ${#files[@]} -gt 0 ] || files=({{ src }})
    python -m ruff check --fix "${files[@]}"
    python -m ruff format "${files[@]}"

# Spell-check the docs: just spell [files]
[group('quality')]
spell *files:
    #!/usr/bin/env bash
    set -euo pipefail
    files=("$@"); [ ${#files[@]} -gt 0 ] || files=(docs)
    python -m codespell_lib --quiet-level=2 {{ spell_ignore }} {{ spell_skip }} "${files[@]}"

# Static type checking
[group('quality')]
types:
    python -m mypy --install-types --non-interactive

# Build the docs into site/ (Zensical). The generated pages (CLI help, the
# API reference) come from dev-env/docs.py; no services needed.
[group('quality')]
docs: spell
    python dev-env/docs.py
    zensical build --clean
    install -D -m 0644 skills/freva/SKILL.md site/skills/freva/SKILL.md

# Serve the docs with live reload on 127.0.0.1:${DOCS_PORT:-8000}
[group('services')]
docs-serve:
    python dev-env/docs.py
    exec zensical serve -a "127.0.0.1:${DOCS_PORT:-8000}" \
      --external-origin "${DOCS_ORIGIN:-http://127.0.0.1:${DOCS_PORT:-8000}}"
