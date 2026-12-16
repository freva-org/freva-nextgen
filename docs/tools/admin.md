# Running tools on a server

freva-rest runs tools through a [jobgate](https://freva-org.github.io/jobgate)
on an HPC submit host. freva-rest is a **caller** of jobgate: it holds a
caller token, and for each user a gateway token, which it gets with the
user's login.

## Settings

All in the [settings reference](../admin/settings.md):

| Setting | What |
|---|---|
| `API_JOBGATE_URL` (`tools.jobgate_url`) | jobgate's base URL; empty: tools can be browsed, not run |
| `API_JOBGATE_CALLER_TOKEN` | freva-rest's caller token at jobgate (`jgc_...`); environment only |
| `API_JOBGATE_TOKEN_KEY` | the key that encrypts the users' gateway tokens; environment only |
| `API_TOOLS_OUTPUT_DIR` (`tools.output_dir`) | where runs write; `{user}`, `{project}`, `{tool}`, `{run}`; `~` is the user's home |
| `API_TOOLS_MAX_FILES` (`tools.max_files`) | the most files a search may hand a run |
| `API_TOOLS_OUTPUT_LIMIT` (`tools.output_limit`) | the most output kept per run, in MB |

Make the key with `freva-rest-token key`. Changing it makes the stored
gateway tokens useless: users then log in once more.

## jobgate

freva-rest asks jobgate to run `freva-client tool exec <run> --host <freva>`
with `FREVA_RUN_TOKEN` set. In jobgate's configuration:

```toml
[programs.freva-client]
path = "/path/on/the/nodes/bin/freva-client"
args_prefix = ["tool"]

[callers.freva]
token_sha256 = ["<sha256 of the caller token>"]
clients = ["<freva-rest's OIDC client id>"]
programs = ["freva-client"]
environment = ["FREVA_RUN_TOKEN"]
```

The compute nodes must reach freva-rest's public URL (`API_PROXY`): the
job reports there. freva-client must be installed where `path` points,
with what the tools need to read data for the databrowser (xarray).

## Installing tools

A tool from [freva-forge](https://github.com/freva-forge) (or any git
repository, or a directory) is installed on the HPC file system and
registered in one step, on a machine that sees that file system, with
git and [pixi](https://pixi.sh):

```console
freva-client tool install freva-forge/animator@v1.2.0 --into /work/freva/tools
freva-client tool install ./my-tool --into /work/freva/tools --replace
```

It puts the tool at `<into>/<name>/<version>`, builds its pixi
environment there (`pixi install --frozen`), records the environment's
activation (e.g. `PROJ_DATA`) so the compute nodes need no pixi, and
registers the manifest with its paths made absolute.

A manifest with absolute paths (an environment you set up yourself) can
be registered directly; the paths must exist on the HPC system (they
aren't checked):

```console
freva-client tool register path/to/freva-tool.toml
freva-client tool register pyproject.toml --replace     # the same version again
freva-client tool hide animator 1.2.0                   # users don't see it
```

Users see the newest version that isn't hidden; older ones can be run by
`--tool-version`.

## The history

Runs live in the project's Mongo database (`runs`, `run_output`,
`run_previews`); the users' gateway tokens in the deployment's database
(`gateway_tokens`, deleted by Mongo when they expire). Every minute
freva-rest asks jobgate about runs that haven't reported for two minutes.
