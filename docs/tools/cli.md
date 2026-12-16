# Tools on the command line

`freva-client tool` runs tools and manages your runs. Please see the
[Installation and configuration](../index.md#install-configure) section
on how to install and configure the command line interface.

```console
$ freva-client tool --help
--8<-- "docs/snippets/cli/tool.txt"
```

## Running a tool

Parameters are `key=value`; a key given twice makes a list. `--follow`
prints the output until the run ends and exits with the tool's exit code.

```console
$ freva-client tool run --help
--8<-- "docs/snippets/cli/tool-run.txt"
```

```console
freva-client tool run animator variable=tas variable=pr fps=12 --caption "for the talk" -f
```

A config file holds every parameter with its help; edit it and run with it:

```console
freva-client tool config animator -o animator.toml
freva-client tool run animator --config animator.toml --follow
freva-client tool config 4f0c2b9e7a1d3c55 --run          # a run's parameters
```

## The history

```console
$ freva-client tool history --help
--8<-- "docs/snippets/cli/tool-history.txt"
```

```console
freva-client tool history --tool animator --status failed
freva-client tool status 4f0c2b9e7a1d3c55
freva-client tool output 4f0c2b9e7a1d3c55 --follow
freva-client tool rerun 4f0c2b9e7a1d3c55 fps=24
freva-client tool edit 4f0c2b9e7a1d3c55 --caption "final" --flag public
freva-client tool cancel 4f0c2b9e7a1d3c55
```

Flags say who sees a run: `private` (you), `shared` (you and the users
given with `--share`), `public` (everyone in the project); `deleted`
hides it from your history.
