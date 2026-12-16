"""The settings reference is made from the code."""

import ast
from pathlib import Path

from freva_rest.config import ServerConfig
from freva_rest.help import main
from freva_rest.settingsdoc import env_names, reference_markdown, settings, toml_keys

SOURCE = """
class ServerConfig(BaseModel):
    a: str = os.getenv("API_A", "")
    b: int = env_to_int("API_B", 3)
    c: Optional[Dict[str, List[str]]] = env_to_dict("API_C") or None
    d: str = "fixed"

    def model_post_init(self, __context=None):
        self.a = self.a or self._read_config("sec", "a_key")
        self.b = self.b or int(self._read_config("sec", "b"))
        for item in self.c or self._read_config("oidc", "c") or []:
            pass
"""


def test_names_from_the_syntax_tree() -> None:
    tree = ast.parse(SOURCE)
    assert env_names(tree) == {"a": "API_A", "b": "API_B", "c": "API_C"}
    assert toml_keys(tree, ("a", "b", "c", "d")) == {
        "a": "sec.a_key",
        "b": "sec.b",
        "c": "oidc.c",
    }


def test_every_setting_has_an_environment_variable() -> None:
    found = {s.name: s for s in settings()}
    assert set(found) == set(ServerConfig.model_fields) - {"debug"}
    assert all(s.env.startswith("API_") for s in found.values())
    assert found["mongo_host"].toml == "mongo_db.hostname"
    assert found["oidc_trusted_issuers"].toml == "oidc.trusted_issuers"
    assert found["oidc_auth_ports"].type == "list of integer"
    assert found["config"].type == "string or path"


def test_page(tmp_path: Path) -> None:
    page = reference_markdown()
    assert "| MongoDB hostname | `API_MONGO_HOST` | `mongo_db.hostname` |" in page
    assert "API_PROJECT_<ID>_NAME" in page
    assert '--8<-- "freva-rest/src/freva_rest/api_config.toml"' in page
    main(["settings", str(tmp_path / "admin" / "settings.md")])
    assert (tmp_path / "admin" / "settings.md").read_text() == page
