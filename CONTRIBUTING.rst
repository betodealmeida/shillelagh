============
Contributing
============

Thanks for wanting to contribute to the project! Here's a quick rundown of how to get it running for development.

Install ``pyenv``
=================

You don't *need* ``pyenv``, but development will be easier with it. Follow `these instructions <https://github.com/pyenv/pyenv#installation>`_ to install it, and then create a virtual environment. Shillelagh requires Python 3.11 or newer. Both dependency workflows test Python 3.11-3.15.

.. code-block:: bash

    $ pyenv install 3.11
    $ pyenv virtualenv 3.11 shillelagh
    $ cd /path/to/shillelagh/
    $ pyenv local shillelagh

Install dependencies
====================

You want to install the package in developer mode (``-e``) with all the dependencies needed for testing:

.. code-block:: bash

    $ pip install -e ".[testing]"

Refreshing pinned dependencies
==============================

The requirement inputs live in ``requirements/*.in``. Regenerate both lockfiles
with the configured uv resolver:

.. code-block:: bash

    $ requirements upgrade

The locks cover Python 3.11 and newer on all platforms, using environment markers
when package versions differ. The test lock includes the base lock so runtime
dependencies stay consistent. Commit the generated ``requirements/*.txt`` files
alongside changes to their inputs.

Install pre-commit hooks
========================

Shillelagh uses a lot of pre-commit hooks.

.. code-block:: bash

    $ pre-commit install

Now, you can run ``pre-commit run`` to check that the files you modified will pass CI.

Running tests
=============

To run tests:

.. code-block:: bash

    $ pytest --cov=src/shillelagh -vv tests/ --doctest-modules src/shillelagh --without-integration --without-slow-integration

Or, if you're using ``pyenv`` and created a virtual environment called ``shillelagh`` you can use the ``Makefile``:

.. code-block:: bash

    $ make test

Shillelagh has unit and integration tests. Don't worry about integration tests: they require credentials in order to run, so you won't be able to run them locally, and the CI tests will fail when you create your PR.
