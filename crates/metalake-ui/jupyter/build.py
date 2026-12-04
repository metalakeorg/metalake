# builds against the installed JupyterLab's metadata: fetching it hits npm/GitHub rate limits

import os
import sys

import jupyterlab
from jupyter_builder.main import main

core = os.path.join(os.path.dirname(jupyterlab.__file__), "staging", "package.json")
sys.argv = ["jupyter-builder", "build", ".", "--core-package-file", core]
sys.exit(main())
