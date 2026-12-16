# The zarr utils command line interface

<a id="zarr-utils-cli"></a>

This section introduces the usage of the `freva-client zarr-utils` sub command.
Please see the [Installation and configuration](../index.md#install-configure) section on how to install and
configure the command line interface.

After successful installation you can use the `freva-client zarr-utils` sub
command

```console
freva-client zarr-utils --help
```

## Converting your data files
You can convert any data files on the data center to zarr stores and serve them
via http(s). To do so use the `convert` sub-command:

```console
freva-client zarr-utils convert --help
```

```console
$ freva-client zarr-utils convert --help
--8<-- "docs/snippets/cli/zarr-utils-convert.txt"
```

The `--public` flag lets you create zarr stores that can be anonymously acceesed.
The `aggregation` flags can be used to aggregate multiple source file into one common zarr store.

!!! warning

    Anyone with this link will be able to access the data. For security reasons
    any public zarr store link has an expiration date after which access isn't
    possible anymore.

### Checking the conversion status

If client tools, like xarray, that access the zarr stores file you can use the
`status` sub-command to get more information about the loading process and
potential issues.

```console
freva-client zarr-utils status --help
```

```console
$ freva-client zarr-utils status --help
--8<-- "docs/snippets/cli/zarr-utils-status.txt"
```
