# Analysis tools

Freva's **tools** are analyses registered with the freva server: a script
or program, described by a manifest that says what parameters it takes.
You run a tool with your parameters; each **run** is a job on the HPC
system, started for you through a job gateway
([jobgate](https://freva-org.github.io/jobgate)).

Every run is kept in your **history**: its parameters, the files its
searches found, its output, its results. You can follow a run while it
goes, run it again with changes, give it a caption and notes, share it,
and add its results to the databrowser.

```console
freva-client tool list
freva-client tool show animator
freva-client tool run animator variable=tas fps=12 --follow
freva-client tool history
```

## How a run goes

1. You ask to run a tool. freva-rest checks your parameters against the
   tool's manifest and fills in the defaults.
2. **Searches run now.** A parameter of type `databrowser` is a search of
   the databrowser; freva-rest runs it and keeps the files it found with
   the run. The tool gets the list of files, so the history says exactly
   which files a run used, and a search without files fails right away,
   not later in a queued job.
3. freva-rest submits the job through jobgate, as you, with a token that
   is good for this run only.
4. In the job, `freva-client tool exec` starts the tool and sends its
   output while it runs, then its results and how it ended.
5. If the job ends without saying so (cancelled, out of time or memory),
   freva-rest learns it from jobgate.

A run is `queued`, `running`, then `completed` or `failed` (the tool's exit
code), or `cancelled`, `timeout`, `out_of_memory`; `broken` if it couldn't
be submitted at all.

## Logging in, and API tokens

The first run needs a login (`freva-client auth`): freva-rest uses it to
get your token at the job gateway, which it keeps (encrypted) for later
runs. An [API token](../auth/client.md) with the `tools` scope can run
tools without a login: creating it, while logged in, makes or renews your
token at the gateway, and the API token ends no later than that one.

## Results

A tool writes into its run's own output directory. It may list its
results in `freva-results.json` there (otherwise every file it wrote is
a result). Images get a preview in the history; data files a tool marks
for the databrowser are added as your [user data](../rest-api/userdata.md),
searchable like any other data.

## More

- [Writing a tool](writing.md): the manifest, the job input, results.
- [Command line](cli.md) and [Python library](python.md).
- [Running tools on a server](admin.md): jobgate, keys, registering tools.
- [The tool API](../rest-api/tools.md), for web apps and jobs.
