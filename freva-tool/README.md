# freva-tool

What a [Freva](https://github.com/freva-org/freva-nextgen) server, its
client and a tool's own tests share about **tools**: the manifest
(`freva-tool.toml`), the job input a run gets, and how a tool is started
and its results read. No server or client needed.

```console
pip install freva-tool
freva-tool check                     # is this a valid tool?
freva-tool try variable=tas --files input_files='data/*.nc'
freva-tool config                    # a config file with the defaults
```

See [writing a tool](https://freva-nextgen.readthedocs.io/en/latest/tools/writing/).
