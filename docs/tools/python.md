# Tools in Python

```python
from freva_client import tools

run = tools.run_tool("animator", {"variable": ["tas"], "fps": 12})
for chunk in tools.output(run["id"], follow=True):
    if chunk.get("end"):
        print("ended:", chunk["status"])
    else:
        print(chunk["text"], end="")
```

::: freva_client.tools
    options:
      show_root_heading: false
      members:
        - list_tools
        - tool_info
        - config
        - run_tool
        - output
        - history
        - run_info
        - run_files
        - run_config
        - change
        - rerun
        - cancel
        - register
        - hide

## Installing tools (admins)

::: freva_client.tool_install
    options:
      show_root_heading: false
      members:
        - install
