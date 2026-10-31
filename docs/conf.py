project = "Luna"
copyright = "Loti-Bot"
author = "Loti-Bot"

extensions = ["myst_parser"]
source_suffix = {".md": "markdown", ".rst": "restructuredtext"}
root_doc = "index"
exclude_patterns = ["_build", "_discord-api-docs/**"]

html_theme = "sphinx_rtd_theme"
html_static_path = ["_discord-api-docs"]
