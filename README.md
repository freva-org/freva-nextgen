# Freva server - client structure

[![License](https://img.shields.io/badge/License-BSD-purple.svg)](LICENSE)
[![PyPI](https://img.shields.io/pypi/pyversions/freva-client.svg)](https://pypi.org/project/freva-client/)
[![Docs](https://img.shields.io/badge/API-Doc-green.svg)](https://freva-org.github.io/freva-nextgen)
[![Tests](https://github.com/freva-org/freva-nextgen/actions/workflows/ci_job.yml/badge.svg)](https://github.com/freva-org/freva-nextgen/actions)
[![Test-Coverage](https://codecov.io/github/freva-org/freva-nextgen/branch/init/graph/badge.svg?token=dGhXxh7uP3)](https://codecov.io/github/freva-org/freva-nextgen)


This is a multi-part repository it contains code for:

- The *freva-rest service* defining rest endpoints
  that make up the freva server services
- The *freva-client* library that provide command line interfaces and python
  libraries for their rest service counterparts.
- The *freva-data-loader-portal* that implements rules of how to open different
  data sources and stream them via zarr.

## Installation for development

1. Make sure you have Python 3.8+ installed.
2. Clone this repository:

    ```console
    git clone --recursive git@github.com:freva-org/freva-nextgen.git
    cd freva-nextgen
    ```

3. Install all components:

    ```console
        make install
    ```

    Alternatively you can create an encapsulated conda enviroment:
    ```console
        conda create -n freva-nextgen cfgrib
        conda run -n freva-nextgen make install
    ```



### Development Environment
Everything runs in containers, driven by [just](https://just.systems) and
`docker compose` (or `podman-compose`):

```console
just setup   # once: certs for the TLS redis and the dev image
just dev     # the services, freva-rest, the data-loader and jobgate, behind :7777
```

`just dev` puts everything behind one port, 7777 (`FREVA_DEV_PORT`), and
routes by host name:

| Address | What |
|---|---|
| `http://localhost:7777`, `http://rest.localhost:7777` | freva-rest |
| `http://keycloak.localhost:7777` | Keycloak (admin: keycloak / secret) |
| `http://jobgate.localhost:7777/api/docs` | jobgate, submitting to a one-node Slurm |

Browsers and curl send `*.localhost` to your machine by themselves; other
programs on the host may need the names in `/etc/hosts`. Log in through
these addresses: Keycloak's tokens carry the address they were asked at as
their issuer, and in `just dev` freva-rest and jobgate expect
`keycloak.localhost:7777`. (The tests keep using `localhost:8080`.)

jobgate comes from a clone of its own in `./jobgate`, not a submodule:
`just dev` clones it if it's missing and fast-forwards it when it's on a
clean `main`; on another branch, or with local changes, it's left alone, so
you can work on both at once. It runs in single-user mode, as the user
`jobgate` in a one-node Slurm container, and lets the caller freva (server
token `jgc_dev-freva`, given to freva-rest as `API_JOBGATE_CALLER_TOKEN`
with `API_JOBGATE_URL`) run this checkout's `freva-client plugin ...`, with
`FREVA_RUN_TOKEN` passed to the job. Its settings are
`dev-env/jobgate/jobgate.toml`; its jobs write to `/tmp/freva-jobgate`
(`FREVA_JOBGATE_OUTPUT`).

The checkout is mounted into the containers, so freva-rest and the
data-loader reload on every edit. `just` alone lists all recipes; the
compose file is `dev-env/docker-compose.yaml`. To use podman:

```console
COMPOSE=podman-compose just dev
```

Log in as yourself: Keycloak knows your user name with the password
`secret`. To try the data portal on your own files, `just dev` shows
freva-rest and the data-loader your `$HOME` read-only at the same path
(another directory: `FREVA_DATA_DIR=/path just dev`):

```console
freva-client auth --host localhost:7777
freva-client zarr-utils convert /home/you/data/tas.nc --host localhost:7777
```

The loader runs as root, like the real one, and checks read permission as
you, so a file you can't read is refused. On an SELinux host, point
`FREVA_DATA_DIR` at a directory labelled for containers: a home directory
is deliberately not relabelled.

Without just, the backing services alone start with
`docker compose -f dev-env/docker-compose.yaml up -d`, and the server with
`python run_server.py --config dev-env/api_config.toml --debug --dev -p 7777 -f`.


### Test users
The following users are available for log on:


- uid: ``<YOUR-USER>``, password: ``secret``
- uid: ``johndoe``, password: ``johndoe123``
- uid: ``janedoe``, password: ``janedoe123``
- uid: ``alicebrown``, password: ``alicebrown123``
- uid: ``bobsmith``, password: ``bobsmith123``
- uid: ``lisajones``, password: ``lisajones123``

`<YOUR-USER>` is the user name that started the compose command.

## Testing

There are four suites, one per package plus one where they meet:

| Suite         | Tests in                          | Needs              |
|---------------|-----------------------------------|--------------------|
| `client`      | `freva-client/tests`              | nothing            |
| `portal`      | `freva-data-portal-worker/tests`  | redis              |
| `rest`        | `freva-rest/tests`                | the services       |
| `integration` | `tests/integration`               | the services; runs freva-rest and the data-loader together |

Each package's tests import only that package, so the packages could leave
the monorepo without breaking their tests. They run in a container on the
Python version of your choice:

```console
just test                  # all suites, then the combined coverage report
just test client           # one suite
just test rest -k flavour  # pytest arguments after the suite
PY=3.14 just test client   # another Python
just test-all client       # every supported Python
just check                 # lint, types and all tests, as CI runs them
```

The tests run against a stack of their own (compose project
`freva-nextgen-test`), so they don't touch the data of `just dev` and a
running dev data-loader can't take their jobs. It stays up between runs;
`just down` stops both stacks.

Each suite writes its own coverage data; `just coverage` combines what ran
into one report (`coverage_report/`) and checks the 98.5% threshold. CI
runs a push only through the suites the change can affect (freva-rest ->
rest + integration, and so on) and every pull request through all of them.

### Creating a test docker container for freva-rest-api and data-loader-worker
This repository defines two docker images that can be used for production

- `freva-rest-api` (restAPI)
- `data-loader-worker` (zarr streaming)


These images are automatically build via the GitHub CI pipeline.
Yet for debugging they can be built using the following commands:

- First setup mulitarch build:
```console
docker run --rm --privileged multiarch/qemu-user-static --reset -p yes && \
 docker buildx create --name multiarch --use && \
 docker buildx inspect --bootstrap
```

- Build for the `data-loader-worker` image for the target platforms
```console
docker buildx build --no-cache --platform linux/amd64,linux/arm64,linux/ppc64le\
    -t ghcr.io/freva-org/freva-data-loader:latest  \
    -t ghcr.io/freva-org/freva-data-loader:<VERSION> \
    --build-arg=VERSION=<VERSION> \
    --build-arg=CMD=data-loader-worker .
```

- Build for the `freva-rest-api` image for the target platforms
```console
docker buildx build --no-cache --platform linux/amd64,linux/arm64,linux/ppc64le\
    -t ghcr.io/freva-org/freva-rest-api:latest  \
    -t ghcr.io/freva-org/freva-rest-api:<VERSION> \
    --build-arg=VERSION=<VERSION> \
    --build-arg=CMD=freva-rest-server .
```

> If you are using podman make sure
> [buildah and qemu are set up for your OS.](https://danmanners.com/posts/2022-01-buildah-multi-arch/).
> You can then replace the `docker buildx` commands with `buildah`.

### Creating a new release.

Once the development is finished and you decide that it's time for a new
release of the software use the following command to trigger a release
procedure:

```console
tox -e release
```

This will check the current version of the `main` branch and trigger
a GitHub continuous integration pipeline to create a new release. The procedure
performs a couple of checks, if theses checks fail please make sure to address
the issues.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
