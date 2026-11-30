Publishing releases
===================

Pushing a release tag publishes the package to PyPI, then builds and uploads
the conda package to the ``accessnri`` channel under the ``main`` label.
Both the normal release and retry workflows use
``ACCESS-NRI/action-build-and-upload-conda-packages@v3.1.0``, as does
``ACCESS-NRI/access-nri-intake-catalog``. This action supports the ``.conda``
package format produced by current conda-build versions.

Retrying a conda release
-----------------------

If a release is already on PyPI but missing from the ``accessnri`` channel:

#. Open the repository's **Actions** tab and select
   **Publish existing release to conda**.
#. Run the workflow from ``main``, supplying the existing release tag
   (for example, ``v0.5.1``). Leave **upload** unchecked to build and test first.
#. After the build succeeds, run it again with **upload** checked.

The retry uses the selected tag's source version and the conda recipe and build
environment from the selected workflow revision. It downloads the existing
source distribution from PyPI, without publishing to PyPI again or changing
the release tag. Uploads use the repository's existing ``anaconda_token`` secret;
the token must have permission to upload to ``accessnri``.

Keep the conda recipe's runtime dependencies aligned with ``pyproject.toml``
and the modules imported by the package. The conda build tests both the package
and its catalog driver import, and runs ``pip check`` in the test environment.
