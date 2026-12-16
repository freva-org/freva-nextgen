# Databrowser python module

<a id="python-zarr-utils"></a>

The following section gives an overview over the usage of the available zarr
uitility python module. Please see the [Installation and configuration](../index.md#install-configure) section on how
to install and configure the `freva-client` library.

## Convert data to zarr
With help of the [`freva_client.zarr_utils.convert`][freva_client.zarr_utils.convert] you can convert
and optionally aggregate your data to zarr.

::: freva_client.zarr_utils.convert

## Check the status of a zarr store

You can use the [`freva_client.zarr_utils.status`][freva_client.zarr_utils.status]: to check the
status of a conversion job. This method can be useful is client tools like
xarray fail to open the remote zarr stores but don't give any describtive
error message. You can then simply occurrences of search results with this
method.

::: freva_client.zarr_utils.status

::: freva_client.utils.types.ZarrOptions
