"""Builds the JupyterLab extension with the core metadata of the installed JupyterLab package. By default, the builder
downloads the metadata from npm or GitHub, and GitHub limits the number of requests."""

import os
import sys

import jupyterlab
from jupyter_builder.main import main

core = os.path.join(os.path.dirname(jupyterlab.__file__), "staging", "package.json")
sys.argv = ["jupyter-builder", "build", ".", "--core-package-file", core]
sys.exit(main())
