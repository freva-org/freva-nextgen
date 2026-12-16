# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### Added
- `freva-client auth --scope` and `authenticate(scopes=...)` request
  fewer scopes than the server's default ones.
- `freva-client auth --flow auto|device|code` and
  `authenticate(flow=...)` choose the login flow; `auto` uses the
  device flow, or the code flow where the server has none.

- One freva-rest can serve several projects, selected by the request's host
  name: `API_PROJECTS`, `API_PROJECTS_DIR` and `API_PROJECT_<ID>_*`.
  Each project has its own search index, Mongo database (search statistics,
  user data) and public URL; flavours are shared by the deployment.
- Project access by role: the token's `roles` claim must hold the
  project's role (default `freva.<project>`, `API_ROLE_PATTERN`).
  Users with `API_ADMIN_ROLE` (default `freva.admin`) are admins of
  every project.
- Read-only service tokens for public websites, configured as hashes
  (`API_SERVICE_TOKENS`, `API_PROJECT_<ID>_SERVICE_TOKENS`). Create
  them with `freva-rest-token new`.
- API tokens (`frvt_...`) with scopes (`search`, `zarr`,
  `userdata`, `flavours`, `tools`, `admin`) and an expiry:
  `/api/freva-nextgen/auth/v2/tokens` and
  `freva-client auth token create|list|revoke`. The client uses a stored
  token, or `FREVA_TOKEN`, instead of a login. Admins can make service
  tokens for websites.
- A project can have its own OIDC client (`API_PROJECT_<ID>_OIDC_CLIENT_ID`).
- The search backend is configurable (`API_SEARCH_BACKEND`): `solr`
  (default) or `memory` (tests).
- Analysis tools, replacing freva-legacy's plugins: a tool is described
  by a manifest (`freva-tool.toml`, or `[tool.freva.tool]` in a
  `pyproject.toml`); admins register them (`freva-client tool register`).
  A run is an HPC job through a jobgate (`API_JOBGATE_URL`,
  `API_JOBGATE_CALLER_TOKEN`, `API_JOBGATE_TOKEN_KEY`): its searches run
  at submit and are kept with it, its output streams while it runs, its
  results get previews and can go to the databrowser as user data. The
  history: filters, caption, notes, flags (private, shared, public,
  deleted), sharing, re-runs. `/api/freva-nextgen/tools/v1`,
  `freva-client tool ...`, `freva_client.tools`.
- `freva-tool`, a new small package: the tool manifest, the job input and
  running a tool, shared by freva-rest, freva-client and the tools.
  `freva-tool check` and `freva-tool try` check a tool and run it locally.
  Manifests may use paths relative to the tool and a pixi environment
  (`environment = { pixi = "default" }`); `freva-client tool install`
  installs a tool (from freva-forge, git or a directory), builds its
  environment and registers it.
- An API token with the `tools` scope gets the user's jobgate token when
  it is made, and ends no later than that token.
- `freva-rest-token key` makes the key for `API_JOBGATE_TOKEN_KEY`.

### Changed
- The API reference at `/api/freva-nextgen/help` is Scalar instead of
  ReDoc. freva-rest serves its files itself, under generic names below
  `/api/freva-nextgen/static/`, or `API_STATIC_URL` (`static_url`)
  names another place serving them, e.g. a CDN.
  `freva-rest-docs static <dir>` copies the files there,
  `freva-rest-docs openapi <file>` writes the OpenAPI schema.
- The docs have a settings reference made from the code, and `llms.txt`,
  `llms-full.txt` and an agent skill (`skills/freva/SKILL.md`) for AI
  agents.
- The docs are Markdown built with Zensical and hosted on Read the Docs
  (freva-nextgen.readthedocs.io), with the same Scalar API reference.
  `just docs` builds them without any services; `just dev` serves them
  live at `docs.localhost:7777`.
- freva-client needs `py-oidc-auth-client>=2611.0.0`, freva-rest
  `py-oidc-auth>=2612.4.0` and `cryptography`.
- freva-client's commands keep the exit code they choose (it was always 1).
- `freva-client auth` is a command group now: `freva-client auth`
  still logs in, `freva-client auth token ...` manages API tokens.
- **Every freva-rest endpoint needs a login** (an OIDC token or a service
  token), searches and the STAC API included. `freva-client` logs in
  before every request.
- freva-rest needs Python 3.12 or newer.

### Fixed
- `freva-client auth --token-file` (and `OIDC_TOKEN_FILE`) was ignored.
- Logins use the callback ports the server announces under
  `/auth/v2/auth-ports` instead of the client library's defaults.
- `freva-client auth --timeout 0` waits indefinitely, as documented.

## v2611.0.0

### Fixed
- RestAPI startup race with Solr and MongoDB

## v2607.8.0

### Added
- Dimension reduction across time and spatial dims (e.g monthly means)

## v2607.1.0

Changed
"""""
- unify and reshape the STAC assets across the static and the API
### Fixed
- unbreak the intake catalogue for multi-valued facets

## v2607.0.0

### Added
- Allow extended-search return arbitrary result fields

## v2606.0.1

### Fixed
- propagate scope into links and scope queryables to visible view

## v2606.0.0

### Added
- STAC API: configurable collection axis path segment with an
  optional `visible_collections` parameter to scope

## v2605.2.3
- improve logging.
- fix Solr facet caching bug.

## v2605.2.2

### Fixed
- bug fix redis connection settings.

## v2605.2.1

### Changed
- improved logging.
- use `uvloop` for non-windows os.
- double check data access permissions for data-loader.
- drop dask distributed clients.

## v2605.1.1

### Added
- add caching of extend solr search query results.

## v2605.1.0

### Added
- add adaptive `facet.method` for faster Solr faceting

### Fixed
- enforce system user access gate in systemuser endpoint

## v2605.0.0

### Fixed
- Fix `data_type` STAC item property name conflict by renaming it to `freva:data_type`

### Changed
- Update `systemuser` endpoint to get IDP `userinfo` query results.

### Added
- Implement user privilege checks in rest-api data-loader RPC

## v2604.1.1

### Added
- Added `/systemuser` to take care of guest user validation.

## v2604.1.0

### Changed
- Added token mint functionality to issue auth-tokens via `py-oidc-auth`
- Added token federation functionality via `py-oidc-auth`

### Fix
- Fixed token storage bug in `freva-client`

## v2603.1.1

### Fix
- Ditch fastapi-third-party-auth dependency entirely from Freva-rest.

## v2603.1.0

### Changed
- Migrate restAPI auth library from fastapi-third-party-auth to py-oidc-auth[fastapi].
- Remove `systemuser` endpoint from the rest-api

## v2603.0.0

### Changed
- Migrate freva-client auth library to py-oidc-auth-client.

## v2601.0.0

### Added
- Faster redis connections.
- Better pre-signed public zarr-store urls.
- Lazy import of 'slow' dependencies.
- Fix issues #65 - recycling redis connections.
- Enabled PKCE for login flow.

## v2511.0.0

### Added
- Support for creating public pre-signed zarr stores.
- On-demand loading for zarr stores.

## v2510.1.2

### Fixed
- Bug fixing.

## v2510.1.1

### Fixed
- Redis connection bug.

## v2510.1.0

### Added
- Add support for remote data on data loader.

### Changed
- The `systemuser` endpoint will not query the systems user database any longer.

## v2510.0.1

### Fixed
- Remove the CORS header from STAC-API, since it's supported on Nginx now.

## v2510.0.0

### Added
- Option to adjust existing flavours from CLI.
- New endpoint to display metadata in zarr format.
- Add update flavour endpoint on the Rest.
- Add update flavour as a functionality on the freva-client.
- Add zarr view endpoint to respond Xarray-HTML formatted response.
- Add logout endpoint to clean the SSO session after use.

### Changed
- Move the client id and secret from search parameter to header.
- Fall back to code login flow if device login flow is not available.

## v2509.1.0

### Changed
- Switched to device login flow for python-lib and cli clients.

## v2509.0.0

### Added
- Custom databrowser search flavours for the restAPI and the client.
- `.well-known` endpoint for clients that need to interact with the OIDC server.
- Possibility to create long lived offline tokens.
- New endpoints for directly streaming data based on file paths.

## v2508.1.0

### Added
- Login timeout option for doing the login.
- Display better information on how to use port forwarding.

## v2507.0.0

### Changed
- Internal changes.
- CLI bug fix.
- Fix STAC-API 405 status code on preflight OPTIONS.
- Polish the STAC-API docs.
- Fix an issue regarding get_metadata on user-data.
- Add better helper on item assets of STAC.
- Change the freva-client to 2508.0.0.

## v2506.0.1

### Changed
- Internal changes.

## v2506.0.0

### Changed
- Moved from password based logins to code based auth flow.

## v2505.0.0

### Changed
- Creation of static STAC catalogues analogous to intake-catalogues.
- Added bounding boxes to search for geographical regions.

## v2408.0.0

### Changed
- Only use OpenID Connect discovery URL for authentication.

## v2403.0.3

### Changed
- Set the Solr request timeout to 30 seconds.

## v2403.0.2

### Added
- Added release procedure.

## v2403.0.1

### Added
- Initial release of the project.
