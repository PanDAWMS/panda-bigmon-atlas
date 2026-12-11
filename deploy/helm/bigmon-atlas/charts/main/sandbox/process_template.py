import os
import re
import glob

# Render all *.template files in this directory by substituting ${VAR}
# placeholders with pod environment variables (same mechanism as panda-k8s).
sandbox_dir = os.path.abspath(os.path.dirname(__file__))
for name in glob.glob(os.path.join(sandbox_dir, '*.template')):
    new_filename = re.sub(r'\.template$', '', name)
    with open(name) as f:
        template = f.read()
        items = re.findall(r'\$\{(\w+)\}', template)
        done_list = set()
        for item in items:
            if item in done_list:
                continue
            done_list.add(item)
            if item in os.environ:
                template = template.replace('${' + item + '}', os.environ[item])
    with open(new_filename, 'w') as f:
        f.write(template)
