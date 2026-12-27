# Maintainers

| Name | GitHub | Area |
|---|---|---|
| Ride7Thus | [@Ride7Thus](https://github.com/Ride7Thus) | everything: service, packaging, releases |

Contact details: [AUTHORS](AUTHORS).

## Contributing

- Bugs and feature requests: [GitHub issues](https://github.com/Ride7Thus/ovirt-autoscaling/issues).
- Changes: pull requests against `master` from a `feature/...` or `fix/...` branch; CI (ruff,
  the OpenAPI contract, the tests on PostgreSQL, MariaDB and SQLite, the notification channels,
  the RPMs) must pass.
- A change of the API regenerates `docs/openapi/autoscaling-v2.yaml`, the contract of
  [ovirt-autoscaling-gui](https://github.com/Ride7Thus/ovirt-autoscaling-gui).

## Releases

Versions `<major>.<minor>.<patch>`: fixes raise the patch version (`2.0.0` -> `2.0.1`), new
functionality the minor version (`2.0.x` -> `2.1.0`). A `.devN` version (`2.1.0.dev0`) builds
RPMs with the release `0.1.devN`.

1. In a `release/<version>` branch, set `__version__` in `ovirt_autoscaling/__init__.py`,
   regenerate the contract (`python -m ovirt_autoscaling.api.openapi`) and add a `%changelog`
   entry to the specs in `packaging/` (`* <date> <name> <<email>> - <version>-1`); commit as
   `build: ovirt-autoscaling-<version>-1`, pull request, merge.
2. Tag the merge commit on `master` with `<version>` and push the tag.
3. `ci.yml` (job `release`) creates the GitHub release with the RPMs and `SHA256SUMS`; a rerun
   replaces the files. `image.yml` pushes `ghcr.io/ride7thus/ovirt-autoscaling:<version>`,
   `:<major>.<minor>` and `:latest`. Both check that the tag matches `__version__`. A new ghcr
   package starts private: make it public once in its package settings.
4. Write the release notes (`gh release edit <version> --notes-file ...`): what is new, the
   packages, upgrade steps.
