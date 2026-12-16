# Writing a tool

A tool is any program that reads a JSON file. Its **manifest** tells freva
its name and version, how to start it, and its parameters: a
`freva-tool.toml` next to the code, or the same keys under
`[tool.freva.tool]` in its `pyproject.toml` (the version then comes from
`[project]`). freva-rest stores the manifest; it never imports the tool.

Tools are shared through [freva-forge](https://github.com/freva-forge):
one repository per tool, with its code, its manifest, and a
[pixi](https://pixi.sh) environment. A tool's repository looks like this:

```text
freva-tool.toml   # the manifest
pixi.toml         # the environment (and pixi.lock)
src/              # the code
tests/            # runs on small sample data
```

```toml
name = "animator"                    # lower case, digits, - and _
version = "1.2.0"                    # PEP 440
title = "Animate a variable"
summary = "Makes an animation of a variable over time."
description = """Longer text, shown by `freva-client tool show`."""
authors = ["Jane Doe <jane@example.org>"]
error_hint = "Shown when a run fails: where to ask for help."

[run]
command = ["python", "src/animate.py"]   # a list, no shell; runs in the tool's directory
environment = { pixi = "default" }       # an environment of the tool's pixi.toml

[run.resources]                      # defaults; a run may ask for others
cpus = 4
mem = "8G"
time = "02:00:00"

[parameters.variable]
type = "databrowser"
search_key = "variable"
search_result = "input_files"
constraint = { time_frequency = "day" }
multiple = true
default = ["tas"]
help = "Variable(s) to animate."

[parameters.fps]
type = "integer"
default = 10
help = "Frames per second."
```

## Paths and the environment

Paths in `[run]` are relative to the tool: `directory` (where the command
runs; default: the tool's own directory) and the environment. A server
installs the tool somewhere (`freva-client tool install`) and makes them
absolute then. `environment = { pixi = "<name>" }` names an environment
of the tool's `pixi.toml`; installing builds it from `pixi.lock`, and the
command's program (`python`) is found in it. Without pixi, `prefix` points
at a conda environment, absolute or relative to the tool.

## Parameters

| Type | Value |
|---|---|
| `string`, `integer`, `float`, `bool` | as in TOML or JSON; strings like `"3"` are fine for numbers |
| `datetime` | ISO 8601; the tool gets it as a string |
| `path` | a path, as a string |
| `range` | `[start, end, step]` (shorter forms allowed) |
| `databrowser` | a facet value of a search, see below |

Every parameter may have `title`, `help`, `default`, `mandatory` (not with
a default), `multiple` (a list of values) and `choices` (for strings and
numbers).

### Searches

`databrowser` parameters with the same `search_result` form one search:
each one's value is the facet `search_key` (default: its own name), and
their `constraint`s are added. freva-rest runs the search when the run is
submitted and the tool gets the files under the `search_result` name. Two
parameters of one search can't use the same facet, constraints must not
contradict each other, and a `search_result` can't be a parameter's name.

Without `search_result`, the value is passed as it is and the tool may
search itself.

## The job input

The command gets the path of the job input as its last argument:

```json
{
  "tool": {"name": "animator", "version": "1.2.0"},
  "run": "4f0c2b9e7a1d3c55",
  "output_dir": "/home/jane/freva/runs/animator/4f0c2b9e7a1d3c55",
  "parameters": {
    "variable": ["tas"],
    "fps": 10,
    "input_files": ["/work/.../tas_day_....nc"]
  }
}
```

It also sits in the output directory as `freva-run.json`; the
environment has `FREVA_RUN_ID` and `FREVA_OUTPUT_DIR`. Write into
`output_dir`; print what the user should see. Exit with `0` on success.

## Results

List what the run made in `<output_dir>/freva-results.json`:

```json
[
  {"path": "plots/tas.png", "caption": "Mean temperature"},
  {"path": "tas_mean.nc", "databrowser": {"project": "my-analysis"}}
]
```

`path` relative to the output directory or absolute; `type` (`image`,
`data`, `text`, `other`) comes from the suffix if it's missing.
`databrowser` adds a data file to the databrowser as the user's data, with
the facets given (needs the `userdata` scope; the file's own metadata
fills in the variable and time). Without the file, every file in the
output directory is a result. Images get a preview (scaled to 800 px if
Pillow is installed in the job's environment).

## Checking and trying it

`freva-tool` (`pip install freva-tool`, no server needed) checks a tool
and runs it on your own computer as a server's job would. Searches don't
run here: give their files with `--files`.

```console
freva-tool check                 # the manifest, and what it points at
freva-tool try fps=24 --files input_files='sample-data/*.nc'
freva-tool config                # a config file with the defaults and help
```

`try` writes the job input and the results to `./freva-runs/<run>/` and
checks `freva-results.json`. With a pixi environment it runs through
`pixi run`.

On a server:

```console
freva-client tool config animator -o animator.toml   # the defaults, with help
freva-client tool run animator --config animator.toml fps=24 --follow
```
