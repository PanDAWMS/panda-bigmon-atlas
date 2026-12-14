"""Render the ConfigMap into a writable volume, failing on missing settings."""
import os
from pathlib import Path
import re
import sys

source = Path(__file__).parent
output = Path(sys.argv[1])
for name in ("00-httpd.conf", "01-oidc.conf"):
    content = ""
    if name == "00-httpd.conf" or "ATLAS_OIDC_CLIENT_ID" in os.environ:
        template = (source / (name + ".template")).read_text()
        content = re.sub(r"\$\{(\w+)\}", lambda match: os.environ[match[1]], template)
    (output / name).write_text(content)
