"""Tool manifests and the input of a run (freva_rest.tools)."""

import json
from datetime import datetime
from typing import Any, Dict, List

import pytest

from freva_rest.databrowser_api.core import facet_filters
from freva_rest.tools import (
    InputError,
    Manifest,
    ManifestError,
    dump_config,
    job_input,
    load_config,
    parse_manifest,
    resolve_parameters,
    search_facets,
)

ANIMATOR = '''
name = "animator"
version = "v1.2.0"
title = "Animate a variable"
summary = "Makes an animation of a variable over time."
description = """Longer text."""
authors = ["Jane Doe <jane@example.org>"]
error_hint = "Ask in the Freva channel."

[run]
command = ["python", "animate.py"]
environment = { prefix = "/work/freva/tools/animator/1.2.0" }

[run.resources]
cpus = 4
mem = "8G"
time = "02:00:00"

[parameters.variable]
type = "databrowser"
search_result = "input_files"
constraint = { time_frequency = "day", product = ["cmip5", "cmip6"] }
multiple = true
default = ["tas"]
help = "Variable(s) to animate."

[parameters.experiment]
type = "databrowser"
search_result = "input_files"
default = "amip"

[parameters.reference]
type = "databrowser"
search_key = "experiment"
search_result = "reference_files"
mandatory = true

[parameters.frequency]
type = "databrowser"
search_key = "time_frequency"
default = "1hr"

[parameters.fps]
type = "integer"
default = 10
help = "Frames per second."

[parameters.scale]
type = "float"
choices = [0.5, 1, 2]
default = 1

[parameters.colormap]
type = "string"
choices = ["viridis", "RdBu_r"]
default = "viridis"

[parameters.loop]
type = "bool"
default = true

[parameters.start]
type = "datetime"
default = 2000-01-01T00:00:00Z

[parameters.levels]
type = "range"
multiple = false
default = [10]

[parameters.mask]
type = "path"
'''


def manifest(text: str = ANIMATOR, source: str = "freva-tool.toml") -> Manifest:
    return parse_manifest(text, source)


def problems(text: str, source: str = "freva-tool.toml") -> str:
    with pytest.raises(ManifestError) as exc:
        parse_manifest(text, source)
    assert str(exc.value).startswith(f"{source}: the tool manifest is invalid")
    return "\n".join(exc.value.problems)


MINIMAL = """
name = "echo"
version = "1"
summary = "Says hello."
authors = ["Me"]
[run]
command = "echo hello world"
"""


class TestManifest:
    def test_full(self) -> None:
        tool = manifest()
        assert tool.name == "animator" and tool.version == "1.2.0"
        assert tool.run.command == ("python", "animate.py")
        assert tool.run.environment.prefix == "/work/freva/tools/animator/1.2.0"
        assert tool.run.resources.cpus == 4 and tool.run.resources.mem == "8G"
        assert list(tool.parameters)[:2] == ["variable", "experiment"]
        assert tool.parameters["scale"].default == 1.0
        assert tool.parameters["scale"].choices == (0.5, 1.0, 2.0)
        assert tool.parameters["start"].default == "2000-01-01T00:00:00+00:00"
        assert tool.parameters["levels"].default == [0.0, 10.0, 1.0]
        assert set(tool.searches()) == {"input_files", "reference_files"}

    def test_minimal(self) -> None:
        tool = manifest(MINIMAL)
        assert tool.run.command == ("echo", "hello", "world")
        assert tool.parameters == {} and tool.run.environment.prefix is None

    def test_pyproject(self) -> None:
        text = """
[project]
name = "my-tool"
version = "0.3.0"

[tool.ruff]
line-length = 88

[tool.freva.tool]
name = "my-tool"
summary = "From a pyproject."
authors = ["Me"]
[tool.freva.tool.run]
command = ["my-tool"]
"""
        tool = manifest(text, "pyproject.toml")
        assert tool.version == "0.3.0"
        text = text.replace('summary = "From', 'version = "1.0"\nsummary = "From')
        assert manifest(text, "pyproject.toml").version == "1.0"

    def test_pyproject_without_a_tool(self) -> None:
        text = '[project]\nname = "x"\n[tool.freva.tools]\nname = "x"\n'
        assert "no [tool.freva.tool] table" in problems(text, "pyproject.toml")
        text = '[tool.freva]\ntool = "x"\n'
        assert "must be a table" in problems(text, "pyproject.toml")

    # The 2024 fix-me examples, in the new format.

    def test_no_name_no_command(self) -> None:
        text = '\nversion = "1"\nsummary = "s"\nauthors = ["a"]\n[run]\n'
        found = problems(text)
        assert "name: Field required" in found
        assert "run.command: Field required" in found

    def test_version(self) -> None:
        assert "'two' is not a PEP 440 version" in problems(
            MINIMAL.replace('version = "1"', 'version = "two"')
        )

    def test_not_toml(self) -> None:
        text = MINIMAL.replace('"echo hello world"', "echo hello world")
        assert "not valid TOML" in problems(text)

    def test_unknown_keys(self) -> None:
        found = problems(
            MINIMAL.replace("[run]", 'dependencies = ["x"]\n[run]\nshell = true')
        )
        assert "dependencies: unknown key" in found
        assert "run.shell: unknown key" in found

    def test_values(self) -> None:
        text = (
            MINIMAL.replace('name = "echo"', 'name = "Echo Tool"')
            + """
[run.resources]
cpus = 0
mem = "lots"
time = "2h"
[run.environment]
prefix = "relative/env"
"""
        )
        found = problems(text)
        for part in (
            "name: 'Echo Tool'",
            "run.resources.cpus",
            "memory like",
            "time like",
            "absolute path",
        ):
            assert part in found
        assert "the command must not be empty" in problems(
            MINIMAL.replace('"echo hello world"', "[]")
        )


def with_parameters(block: str) -> str:
    return MINIMAL + block


class TestParameterRules:
    @pytest.mark.parametrize(
        "block, message",
        [
            ('[parameters.p]\ntype = "complex"', "parameters.p: Input tag 'complex'"),
            ("[parameters.p]\nhelp = 'no type'", "Unable to extract tag"),
            (
                '[parameters.p]\ntype = "integer"\nmandatory = true\ndefault = 1',
                "mandatory and default exclude each other",
            ),
            (
                '[parameters.p]\ntype = "integer"\ndefault = [1, 2]',
                "set multiple = true for lists",
            ),
            (
                '[parameters.p]\ntype = "integer"\ndefault = "ten"',
                "expected an integer",
            ),
            ('[parameters.p]\ntype = "integer"\ndefault = true', "got a boolean"),
            (
                '[parameters.p]\ntype = "bool"\nchoices = [true]',
                "only string, integer and float take choices",
            ),
            ('[parameters.p]\ntype = "string"\nchoices = []', "must not be empty"),
            (
                '[parameters.p]\ntype = "string"\nchoices = ["a"]\ndefault = "b"',
                "'b' is not one of 'a'",
            ),
            ('[parameters.p]\ntype = "range"\nmultiple = true', "several ranges"),
            ('[parameters.p]\ntype = "range"\ndefault = [1, 2, 0]', "must not be 0"),
            ('[parameters.p]\ntype = "range"\ndefault = [5, 1, 1]', "never ends"),
            (
                '[parameters.p]\ntype = "range"\ndefault = [1, 2, 3, 4]',
                "expected [end]",
            ),
            ('[parameters.p]\ntype = "datetime"\ndefault = "soon"', "ISO 8601"),
            ('[parameters.p]\ntype = "path"\ndefault = " "', "empty string"),
            ('[parameters."p q"]\ntype = "string"', "not a valid parameter name"),
            (
                '[parameters.p]\ntype = "databrowser"\nsearch_key = "a-b"',
                "not a valid facet name",
            ),
            (
                '[parameters.p]\ntype = "databrowser"\nconstraint = {"a b" = "x"}',
                "not a valid facet name",
            ),
            (
                '[parameters.p]\ntype = "databrowser"\nsearch_result = "a b"',
                "not a valid name for a search result",
            ),
        ],
    )
    def test_refused(self, block: str, message: str) -> None:
        assert message in problems(with_parameters(block))

    def test_lists_and_strings(self) -> None:
        tool = manifest(
            with_parameters(
                """
[parameters.n]
type = "integer"
multiple = true
default = [1, "2", 3.0]
[parameters.yes]
type = "bool"
default = "yes"
[parameters.label]
type = "string"
default = 3
[parameters.r]
type = "range"
default = "1:5:0.5"
[parameters.r2]
type = "range"
default = [2, 4]
"""
            )
        )
        assert tool.parameters["n"].default == [1, 2, 3]
        assert tool.parameters["yes"].default is True
        assert tool.parameters["label"].default == "3"
        assert tool.parameters["r"].default == [1.0, 5.0, 0.5]
        assert tool.parameters["r2"].default == [2.0, 4.0, 1.0]


class TestCoercion:
    @pytest.mark.parametrize(
        "kind, value, expected",
        [
            ("float", "2.5", 2.5),
            ("float", 3, 3.0),
            ("bool", 1, True),
            ("bool", "OFF", False),
            ("string", 2.5, "2.5"),
            ("datetime", "2000-01-02", "2000-01-02T00:00:00"),
        ],
    )
    def test_accepted(self, kind: str, value: Any, expected: Any) -> None:
        tool = manifest(with_parameters(f'[parameters.p]\ntype = "{kind}"'))
        assert resolve_parameters(tool, {"p": value})["p"] == expected

    @pytest.mark.parametrize(
        "kind, value, message",
        [
            ("float", True, "got a boolean"),
            ("float", "much", "expected a number"),
            ("bool", 2, "expected true or false"),
            ("string", {"a": 1}, "expected a string"),
            ("datetime", 2000, "ISO 8601"),
            ("integer", 2.5, "expected an integer"),
        ],
    )
    def test_refused(self, kind: str, value: Any, message: str) -> None:
        tool = manifest(with_parameters(f'[parameters.p]\ntype = "{kind}"'))
        with pytest.raises(InputError, match=message):
            resolve_parameters(tool, {"p": value})

    def test_config_of_odd_values(self) -> None:
        tool = manifest(with_parameters('[parameters.p]\ntype = "string"'))
        with pytest.raises(TypeError, match="Can't write"):
            dump_config(tool, {"p": {"a": 1}})


class TestSearchRules:
    @pytest.mark.parametrize(
        "block, message",
        [
            (
                """
[parameters.input_files]
type = "string"
[parameters.v]
type = "databrowser"
search_result = "input_files"
""",
                "search_result 'input_files' is also the name of a parameter",
            ),
            (
                """
[parameters.a]
type = "databrowser"
search_key = "experiment"
search_result = "files"
[parameters.b]
type = "databrowser"
search_key = "experiment"
search_result = "files"
""",
                "parameters 'a' and 'b' both set the facet 'experiment'",
            ),
            (
                """
[parameters.variable]
type = "databrowser"
search_result = "files"
[parameters.experiment]
type = "databrowser"
search_result = "files"
constraint = { variable = "tas" }
""",
                "the constraint 'variable' of 'experiment' fixes the facet",
            ),
            (
                """
[parameters.variable]
type = "databrowser"
search_result = "files"
constraint = { product = "cmip6" }
[parameters.experiment]
type = "databrowser"
search_result = "files"
constraint = { product = ["cmip5"] }
""",
                "the constraints 'product' of 'variable' and 'experiment' differ",
            ),
        ],
    )
    def test_refused(self, block: str, message: str) -> None:
        assert message in problems(with_parameters(block))

    def test_separate_searches_may_overlap(self) -> None:
        tool = manifest()
        assert tool.searches()["reference_files"]["reference"].facet("reference") == (
            "experiment"
        )


class TestResolve:
    def test_defaults(self) -> None:
        tool = manifest()
        with pytest.raises(InputError) as exc:
            resolve_parameters(tool, {})
        assert exc.value.problems == ["reference: mandatory, but not given"]
        values = resolve_parameters(tool, {"reference": "historical"})
        assert list(values) == list(tool.parameters)
        assert values["variable"] == ["tas"] and values["fps"] == 10
        assert values["mask"] is None and values["reference"] == "historical"

    def test_given(self) -> None:
        values = resolve_parameters(
            manifest(),
            {
                "reference": "historical",
                "variable": "pr",
                "fps": "24",
                "scale": "2",
                "loop": "no",
                "start": datetime(1990, 1, 1),
                "levels": "0:100:10",
                "mask": "/work/mask.nc",
            },
        )
        assert values["variable"] == ["pr"] and values["fps"] == 24
        assert values["scale"] == 2.0 and values["loop"] is False
        assert values["start"] == "1990-01-01T00:00:00"
        assert values["levels"] == [0.0, 100.0, 10.0]
        json.dumps(values)

    def test_problems_all_at_once(self) -> None:
        with pytest.raises(InputError) as exc:
            resolve_parameters(
                manifest(),
                {
                    "reference": None,
                    "fps": "fast",
                    "colormap": "jet",
                    "scale": [1, 2],
                    "colour": "red",
                },
            )
        found = "\n".join(exc.value.problems)
        assert str(exc.value).startswith("Parameters of animator:")
        for part in (
            "unknown: colour (known: variable,",
            "reference: mandatory",
            "fps: expected an integer",
            "colormap: 'jet' is not one of",
            "scale: expected one value, got a list",
        ):
            assert part in found


class TestSearches:
    def test_facets(self) -> None:
        tool = manifest()
        values = resolve_parameters(tool, {"reference": "historical"})
        searches = search_facets(tool, values)
        assert searches == {
            "input_files": {
                "variable": ["tas"],
                "experiment": ["amip"],
                "time_frequency": ["day"],
                "product": ["cmip5", "cmip6"],
            },
            "reference_files": {"experiment": ["historical"]},
        }
        # The facets are the databrowser's: its filters take them.
        assert len(facet_filters(searches["input_files"], ())) == 4

    def test_no_values_no_search(self) -> None:
        tool = manifest()
        values = resolve_parameters(
            tool, {"reference": "historical", "variable": [], "experiment": None}
        )
        values["variable"] = None
        values["experiment"] = None
        assert "input_files" not in search_facets(tool, values)


class TestJobInput:
    def test_job_input(self) -> None:
        tool = manifest()
        values = resolve_parameters(tool, {"reference": "historical"})
        files: Dict[str, List[str]] = {"input_files": ["/work/a.nc", "/work/b.nc"]}
        data = job_input(tool, "r-1", "/work/out/r-1", values, files)
        assert data["tool"] == {"name": "animator", "version": "1.2.0"}
        assert data["run"] == "r-1" and data["output_dir"] == "/work/out/r-1"
        parameters: Dict[str, Any] = data["parameters"]
        assert parameters["input_files"] == ["/work/a.nc", "/work/b.nc"]
        assert parameters["reference_files"] == []
        assert parameters["frequency"] == "1hr" and parameters["fps"] == 10
        assert json.loads(json.dumps(data)) == data

    def test_unknown_search(self) -> None:
        tool = manifest()
        values = resolve_parameters(tool, {"reference": "historical"})
        with pytest.raises(ValueError, match="No such search in animator: other"):
            job_input(tool, "r", "/o", values, {"other": []})


class TestConfig:
    def test_round_trip(self) -> None:
        tool = manifest()
        values = resolve_parameters(
            tool, {"reference": "historical", "mask": 'C:\\odd "path"'}
        )
        text = dump_config(tool, values)
        assert text.startswith("# animator 1.2.0: Makes an animation")
        assert "# Frames per second.\n# (integer)\nfps = 10" in text
        assert '# (databrowser, several)\nvariable = ["tas"]' in text
        assert '# (string, one of "viridis", "RdBu_r")' in text
        assert "# (databrowser, mandatory)" in text
        assert resolve_parameters(tool, load_config(text)) == values

    def test_defaults_and_unset(self) -> None:
        tool = manifest()
        text = dump_config(manifest(MINIMAL))
        assert text.endswith("[parameters]\n")
        with pytest.raises(InputError):
            dump_config(tool)  # the mandatory reference has no default
        values = resolve_parameters(tool, {"reference": "x"})
        values["mask"] = None
        assert "# mask =" in dump_config(tool, values)

    def test_special_floats(self) -> None:
        tool = manifest(
            with_parameters('[parameters.x]\ntype = "float"\nmultiple = true')
        )
        text = dump_config(tool, {"x": [float("nan"), float("inf"), -float("inf")]})
        assert "x = [nan, inf, -inf]" in text

    def test_load(self) -> None:
        assert load_config("fps = 3") == {"fps": 3}
        assert load_config("[parameters]\nfps = 3") == {"fps": 3}
        with pytest.raises(ValueError, match="not valid TOML"):
            load_config("fps = ")
        with pytest.raises(ValueError, match="must be a table"):
            load_config('parameters = "x"')
