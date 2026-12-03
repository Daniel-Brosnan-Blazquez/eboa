# Publishing EBOA

EBOA distribution package's name is `eboa`. The version and all package metadata live in
the file `pyproject.toml`. Follow the next steps to build, install and publish a release in PyPI.

## Build and validate locally

Use a virtual environment with Python 3.9 or newer (e.g. the environment inside the development container).

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip build twine
python -m build
python -m twine check --strict dist/*
python tools/check_distribution.py dist
```

Start with an empty `dist` directory for each release. The default `build`
command creates a source distribution and builds the wheel from that source
distribution, checking that it is self-contained. Both artifacts contain the
MIT license and authors. The wheel includes the `eboa` and `rboa` Python packages,
command scripts, and runtime assets inside the `eboa` package: `config`, `cron`,
`datamodel`, `schemas` and `scripts`. Locate these assets using
`importlib.resources.files("eboa")`; the commands are also installed into the
environment's `bin` directory. RBOA reporting commands, configuration, schema and tests are maintained in this
repository and ship with EBOA.

The packaging workflow checks metadata and archive contents, installs the wheel
with all runtime dependencies, checks dependency consistency, and smoke tests
imports, package resources, database initializer defaults and commands outside
the checkout on Python 3.9 and 3.11. Initializer checks intercept database commands
without executing them. The separate
Docker integration workflow tests database behavior.

## Configure PyPI Trusted Publishing once

1. Sign in to the PyPI account that will own EBOA. If `eboa` does not exist yet,
   create a [pending publisher](https://pypi.org/manage/account/publishing/).
   Otherwise, add a publisher in the existing project's Publishing settings.
2. Select GitHub and enter these exact values:

   | Field | Value |
   | --- | --- |
   | PyPI project name (pending publisher only) | `eboa` |
   | Repository owner | `danielbrosnan` |
   | Repository name | `eboa` |
   | Workflow filename | `eboa-publish.yml` |
   | Environment name | `pypi` |

3. In GitHub repository settings, create the `pypi` environment. Configure any
   required reviewers and release tag restrictions appropriate for the project.

No PyPI API token or GitHub secret is needed. The publishing job requests a
short-lived credential using GitHub's OIDC identity. See the official
[PyPI Trusted Publishing guide](https://docs.pypi.org/trusted-publishers/using-a-publisher/).

The package name was absent from the public PyPI API when this setup was
prepared; availability is only confirmed when the project is registered.

## Publish a release

1. Set a new, unused version in `pyproject.toml` (currently `1.0.7`) and commit
   the release changes. Push the commit and wait for packaging and integration
   checks to pass.
2. Create a GitHub release pointing to that commit with a tag matching the
   version, for example `v1.0.7`. Publishing the release triggers the workflow.
3. The workflow builds and verifies both distributions, checks that the release
   tag matches the package version, and uploads the verified Python 3.11 build
   artifacts to PyPI through the `pypi` environment.
4. Verify the project page and install the released version in a fresh virtual
   environment with `python -m pip install eboa==1.0.7`.

Push and pull request events only build and validate; they do not publish.
PyPI does not allow replacing previously uploaded files. Fixes to a published
release require a new version and release tag.

## Manual upload

After the same local build and validation, maintainers with a project-scoped
PyPI API token can upload the artifacts interactively:

```bash
python -m twine upload dist/*
```

Use `__token__` as the username and enter the token at the password prompt.
For a trial upload, use `python -m twine upload --repository testpypi dist/*`
with a separate TestPyPI account and token. Uploading is a separate release
action; building the artifacts locally does not publish anything.
