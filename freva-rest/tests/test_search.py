"""Tests for the backend neutral search (freva_rest.search).

The renderer and the memory backend are tested without any service. The
last class runs the same requests against Solr (with the mock data) and the
memory backend (with the same data) and expects the same answers: that is
what keeps the two backends, and with them the query model, honest.
"""

import json
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, Iterator, List, Tuple

import pytest
import requests

from freva_rest.config import ServerConfig
from freva_rest.databrowser_api.core import (
    bbox_filter,
    facet_filters,
    request_key,
    split_values,
    time_filter,
    user_filter,
)
from freva_rest.exceptions import ValidationError
from freva_rest.projects.names import Collections
from freva_rest.search import (
    FIRST_PAGE,
    SEQ,
    And,
    Contains,
    Exists,
    InvalidField,
    Node,
    Not,
    Or,
    Period,
    Phrase,
    Range,
    SearchRequest,
    SearchResponse,
    Shape,
    SortKey,
    Term,
    UnknownBackend,
    any_of,
    backend_names,
    make_backend,
)
from freva_rest.search.memory import MemoryBackend, matches
from freva_rest.search.query import (
    fields_of,
    parse_envelope,
    parse_interval,
    walk,
)
from freva_rest.search.solr import from_solr, render, to_params

MOCK_DIR = Path(__file__).parents[1] / "src" / "freva_rest" / "databrowser_api" / "mock"
COLLECTIONS = Collections(files="files", latest="latest")


def mock_docs(core: str) -> List[Dict[str, Any]]:
    """The mock data of one core, as the Solr loader reads it."""
    text = (MOCK_DIR / f"{core}.json").read_text()
    docs: List[Dict[str, Any]] = json.loads(text.replace("$CWD", str(MOCK_DIR)))
    return docs


@pytest.fixture()
def memory() -> Iterator[MemoryBackend]:
    """A memory backend holding the mock data."""
    backend = MemoryBackend("test://mock", COLLECTIONS)
    backend.clear()
    backend.load(mock_docs("latest"), versions=False)
    backend.load(mock_docs("files"), versions=True)
    yield backend
    backend.clear()


class TestModel:
    """The query model itself."""

    def test_invalid_field_names(self) -> None:
        for bad in ("", "a b", "x:y", "1st", "a)OR(b", "project*"):
            with pytest.raises(InvalidField):
                Term(bad, "x")
        with pytest.raises(InvalidField):
            SearchRequest(fields=("ok", "not ok"))
        with pytest.raises(InvalidField):
            SortKey("a-b")
        assert Exists(SEQ).field == SEQ

    def test_invalid_time_bounds(self) -> None:
        with pytest.raises(ValueError):
            Period("2000] OR *:* OR [", "2001")
        assert Period("2000-01-01T00:00:00", "*").end == "*"

    def test_nodes_are_hashable(self) -> None:
        request = SearchRequest(
            filters=(And(Term("a", "b"), Not(Or(Exists("c")))),),
            facets=("a",),
        )
        assert hash(request) == hash(
            SearchRequest(
                filters=(And(Term("a", "b"), Not(Or(Exists("c")))),),
                facets=("a",),
            )
        )

    def test_any_of(self) -> None:
        assert any_of("a", ("x",)) == Term("a", "x")
        assert any_of("a", ("x", "y")) == Or(Term("a", "x"), Term("a", "y"))

    def test_walk_and_fields(self) -> None:
        node = And(Term("a", "x"), Not(Or(Exists("b"), Period("1", "2"))))
        assert len(walk(node)) == 6
        assert fields_of(node) == {"a", "b", "time"}

    def test_flat_facets(self) -> None:
        response = SearchResponse(facets={"a": [("x", 2), ("y", 1)]})
        assert response.flat_facets() == {"a": ["x", 2, "y", 1]}
        assert response.ok
        assert not SearchResponse(status=400).ok

    def test_parse_envelope(self) -> None:
        assert parse_envelope(["ENVELOPE(-10, 10, 50,-50)"]) == (-10, 10, 50, -50)
        assert parse_envelope("POINT(1 2)") is None
        assert parse_envelope("ENVELOPE(a, b, c, d)") is None
        assert parse_envelope([]) is None
        assert parse_envelope(None) is None

    def test_parse_interval(self) -> None:
        assert parse_interval("[2000 TO 2001-02]") == ("2000", "2001-02")
        assert parse_interval(["[* TO 2001]"]) == ("*", "2001")
        assert parse_interval("2000-01") == ("2000-01", "2000-01")
        assert parse_interval("[2000]") is None
        assert parse_interval(5) is None


class TestRender:
    """Neutral nodes -> Solr query strings."""

    @pytest.mark.parametrize(
        "node,expected",
        [
            (Term("project", "cmip6"), "project:(cmip6)"),
            (Term("file", "/a/b-c.nc"), "file:(\\/a\\/b\\-c.nc)"),
            (Term("model", "mpi*"), "model:(mpi*)"),
            (
                Or(Term("variable", "tas"), Term("variable", "pr")),
                "variable:(tas OR pr)",
            ),
            (Phrase("product", "foo:bar"), 'product:"foo\\:bar"'),
            (Phrase("a", 'say "hi"'), 'a:"say \\"hi\\""'),
            (Phrase(SEQ, 42), "_version_:42"),
            (Phrase("flag", True), "flag:true"),
            (Range("time", "2000", "2001"), "time:[2000 TO 2001]"),
            (Range("x", upper="y", include_upper=False), "x:{* TO y}"),
            (Range("x", lower="y", include_lower=False), "x:{y TO *}"),
            (Range("x", lower="y"), "x:[y TO *]"),
            (Range("x", lower=1, upper=2, include_upper=False), "x:[1 TO 2}"),
            (Range("x", lower="a b] OR *:*"), 'x:["a b] OR *:*" TO *]'),
            (Range(SEQ, lower=5, include_lower=False), "_version_:{5 TO *}"),
            (Contains("model", "a b:c"), "model:*a\\ b\\:c*"),
            (Exists("user"), "user:[* TO *]"),
            (Not(Exists("user")), "-user:[* TO *]"),
            (
                Period("2000-01-01T00:00:00", "2001-01-01T00:00:00", "within"),
                "{!field f=time op=Within}[2000-01-01T00:00:00 TO 2001-01-01T00:00:00]",
            ),
            (
                Shape(-10, 10, -20, 20),
                'bbox:"Intersects(ENVELOPE(-10,10,20,-20))"',
            ),
            (Shape(0.5, 1, 2, 3, "contains"), 'bbox:"Contains(ENVELOPE(0.5,1,3,2))"'),
            (And(), "*:*"),
            (Or(), "-*:*"),
            (And(Term("a", "x")), "a:(x)"),
            (Or(Term("a", "x")), "a:(x)"),
            (And(Term("a", "x"), Not(Term("b", "y"))), "a:(x) AND -b:(y)"),
            (Not(Or(Term("a", "x"), Term("a", "y"))), "-a:(x OR y)"),
            (Or(Term("a", "x"), Term("b", "y")), "a:(x) OR b:(y)"),
        ],
    )
    def test_top_level(self, node: Node, expected: str) -> None:
        assert render(node) == expected

    def test_nested(self) -> None:
        # a negation under an OR needs a positive clause to subtract from
        assert (
            render(Or(Term("a", "x"), Not(Term("b", "y")))) == "a:(x) OR (*:* -b:(y))"
        )
        # a purely negative AND under an OR, too
        assert (
            render(Or(Term("a", "x"), And(Not(Exists("b")), Not(Exists("c")))))
            == "a:(x) OR (*:* AND -b:[* TO *] AND -c:[* TO *])"
        )
        # local params only work at the start of a query string
        assert (
            render(Or(Term("a", "x"), Period("1", "2")))
            == 'a:(x) OR _query_:"{!field f=time op=Intersects}[1 TO 2]"'
        )
        assert render(Not(And(Term("a", "x"), Term("b", "y")))) == (
            "-(a:(x) AND b:(y))"
        )
        assert render(Or(Term("a", "x"), Or())) == "a:(x) OR (*:* -*:*)"
        assert render(And(Term("a", "x"), Or())) == "a:(x) AND -*:*"


class TestSolrParams:
    """SearchRequest -> Solr parameters, Solr answers -> SearchResponse."""

    def test_defaults(self) -> None:
        params = to_params(SearchRequest())
        assert params == {"q": "*:*", "wt": "json", "rows": "10", "start": "0"}

    def test_full(self) -> None:
        params = to_params(
            SearchRequest(
                filters=(Term("a", "x"), Exists("b")),
                fields=("file", SEQ),
                facets=("a", "b"),
                rows=5,
                sort=(SortKey(SEQ), SortKey("file", descending=True)),
                cursor=FIRST_PAGE,
            )
        )
        assert params["fq"] == ["a:(x)", "b:[* TO *]"]
        assert params["fl"] == "file,_version_"
        assert params["sort"] == "_version_ asc,file desc"
        assert params["cursorMark"] == "*"
        assert "start" not in params
        assert params["facet.field"] == ["a", "b"]
        assert "facet.method" not in params

    def test_unselective_facets_use_enum(self) -> None:
        params = to_params(SearchRequest(filters=(Not(Exists("user")),), facets=("a",)))
        assert params["facet.method"] == "enum"

    def test_from_solr(self) -> None:
        request = SearchRequest(facets=("project",), cursor="abc")
        data = {
            "response": {"numFound": 3, "docs": [{"file": "x", "_version_": 7}]},
            "facet_counts": {"facet_fields": {"project": ["cmip6", 2, "obs", 1]}},
            "nextCursorMark": "def",
        }
        response = from_solr(200, data, request)
        assert response.total == 3
        assert response.docs == [{"file": "x", SEQ: 7}]
        assert response.facets == {"project": [("cmip6", 2), ("obs", 1)]}
        assert response.next_cursor == "def"
        done = from_solr(200, {**data, "nextCursorMark": "abc"}, request)
        assert done.next_cursor is None
        assert from_solr(400, {}, request).total == 0


class TestRegistry:
    """Selecting a backend by name."""

    def test_names(self) -> None:
        assert {"solr", "memory"} <= set(backend_names())

    def test_unknown(self) -> None:
        with pytest.raises(UnknownBackend):
            make_backend("elastic", "http://x", COLLECTIONS)

    def test_config_selects_backend(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("API_TESTS", "1")
        cfg = ServerConfig(search_backend="memory", solr_core="files")
        backend = cfg.search()
        assert isinstance(backend, MemoryBackend)
        assert backend.collections == COLLECTIONS
        assert ServerConfig(solr_core="files").search_backend == "solr"


class TestDatabrowserFilters:
    """freva search parameters -> filters."""

    def test_split_values(self) -> None:
        assert split_values("model", ["A", "not B", "!c", "-d", ""], False) == (
            ("a",),
            ("b", "c", "d"),
        )
        assert split_values("model_not_", ["x"], False) == ((), ("x",))
        assert split_values("file", ["/A"], True) == (("/A",), ())

    def test_facet_filters(self) -> None:
        filters = facet_filters(
            {
                "model": ["a", "not b"],
                "zarr_stream": ["true"],
                "experiment_not_": ["c"],
            },
            ("file", "uri"),
        )
        assert filters == (
            Term("model", "a"),
            Not(Term("model", "b")),
            Not(Term("experiment", "c")),
        )

    def test_user_filter(self) -> None:
        assert user_filter("user") == Exists("user")
        assert user_filter("freva") == Not(Exists("user"))

    def test_time_filter(self) -> None:
        assert time_filter("") == ()
        (period,) = time_filter("2000 to 2001-06", "strict")
        assert period == Period("2000-01-01T00:00:00", "2001-06-30T23:59:59", "within")
        with pytest.raises(ValidationError):
            time_filter("2000", "bogus")
        with pytest.raises(ValidationError):
            time_filter("not a date")

    def test_bbox_filter(self) -> None:
        assert bbox_filter("") == ()
        assert bbox_filter("-10, 10, -20, 20", "file") == (
            Shape(-10, 10, -20, 20, "contains"),
        )
        for bad, select in (
            ("0,1,2,3", "bogus"),
            ("a,b,c,d", "flexible"),
            ("0,200,0,1", "flexible"),
            ("0,1,0,100", "flexible"),
        ):
            with pytest.raises(ValidationError):
                bbox_filter(bad, select)

    def test_request_key(self) -> None:
        one = request_key("solr|x", "file", SearchRequest(rows=1))
        assert one == request_key("solr|x", "file", SearchRequest(rows=1))
        assert one != request_key("solr|x", "uri", SearchRequest(rows=1))
        assert one != request_key("solr|y", "file", SearchRequest(rows=1))


class TestMemoryBackend:
    """The memory backend on the mock data."""

    @pytest.mark.asyncio
    async def test_search_and_facets(self, memory: MemoryBackend) -> None:
        response = await memory.search(
            SearchRequest(
                filters=(Term("project", "CMIP6"),),
                facets=("variable",),
                fields=("file",),
                rows=2,
            )
        )
        assert response.total == 4
        assert len(response.docs) == 2
        assert set(response.docs[0]) == {"file"}
        assert sum(n for _, n in response.facets["variable"]) >= 4

    @pytest.mark.asyncio
    async def test_versions(self, memory: MemoryBackend) -> None:
        latest = await memory.search(SearchRequest(rows=0))
        files = await memory.search(SearchRequest(rows=0, versions=True))
        assert (latest.total, files.total) == (71, 74)

    @pytest.mark.asyncio
    async def test_cursor_paging(self, memory: MemoryBackend) -> None:
        seen: List[str] = []
        request = SearchRequest(
            fields=("file",), rows=20, sort=(SortKey("file"),), cursor=FIRST_PAGE
        )
        while True:
            response = await memory.search(request)
            seen.extend(d["file"] for d in response.docs)
            if response.next_cursor is None:
                break
            request = replace(request, cursor=response.next_cursor)
        assert len(seen) == len(set(seen)) == 71
        assert seen == sorted(seen)
        streamed = [
            d["file"]
            async for d in memory.iter_docs(
                SearchRequest(fields=("file",), sort=(SortKey("file"),))
            )
        ]
        assert streamed == seen

    @pytest.mark.asyncio
    async def test_add_and_delete(self, memory: MemoryBackend) -> None:
        doc = {"file": "/x/y.nc", "uri": "/x/y.nc", "user": ["me"], "variable": ["t"]}
        assert await memory.add([doc]) == 1
        found = await memory.search(SearchRequest(filters=(Exists("user"),)))
        assert found.total == 1
        assert isinstance(found.docs[0][SEQ], int)
        await memory.delete((Term("user", "me"),))
        found = await memory.search(SearchRequest(filters=(Exists("user"),)))
        assert found.total == 0

    def test_list_fields(self, memory: MemoryBackend) -> None:
        fields = memory.list_fields()
        assert "project" in fields and "variable" in fields
        assert "bbox" not in fields and "file" not in fields

    def test_matches(self) -> None:
        doc = {
            "model": ["MPI-ESM"],
            "time": "[2000-01-01T00:00 TO 2000-12-31T00:00]",
            "bbox": ["ENVELOPE(0, 10, 10, 0)"],
            "size": 5,
        }
        assert matches(doc, Term("model", "mpi*"))
        assert matches(doc, Term("model", "esm"))
        assert not matches(doc, Term("model", "cesm"))
        assert matches(doc, Phrase("model", "mpi-esm"))
        assert matches(doc, Phrase("size", 5))
        assert matches(doc, Contains("model", "i-e"))
        assert matches(doc, Range("size", 1, 5))
        assert not matches(doc, Range("size", 1, 5, include_upper=False))
        assert not matches(doc, Range("size", 5, None, include_lower=False))
        assert matches(doc, Range("model", "a", "z"))
        assert matches(doc, Range("time", "2000-06", None))
        assert not matches(doc, Range("time", "2001", None))
        assert matches(doc, Period("2000-06", "2001", "intersects"))
        assert not matches(doc, Period("2000-06", "2001", "within"))
        assert matches(doc, Period("2000-06", "2000-07", "contains"))
        assert matches(doc, Period("*", "*", "within"))
        assert matches(doc, Shape(5, 20, 5, 20))
        assert not matches(doc, Shape(5, 20, 5, 20, "within"))
        assert matches(doc, Shape(-1, 11, -1, 11, "within"))
        assert matches(doc, Shape(2, 3, 2, 3, "contains"))
        assert not matches({"bbox": "nonsense"}, Shape(0, 1, 0, 1))
        assert not matches({"time": "x"}, Period("2000", "2001"))
        assert not matches(doc, Exists("missing"))
        assert matches(doc, Not(Or()))
        assert matches(doc, And())


EQUIVALENT: List[Tuple[str, Tuple[Node, ...], bool]] = [
    ("everything", (), False),
    ("all versions", (), True),
    ("term", (Term("project", "observations"),), False),
    ("upper case term", (Term("project", "CMIP6"),), True),
    ("glob", (Term("model", "cpc*"),), False),
    ("any of", (any_of("variable", ("tas", "ua")),), True),
    ("negation", (Not(Term("experiment", "cmorph")),), False),
    (
        "negation in or",
        (Or(Term("project", "cmip6"), Not(Term("variable", "pr"))),),
        False,
    ),
    ("phrase on file", (Phrase("file", "does-not-exist"),), False),
    ("exists", (Exists("ensemble"),), False),
    ("missing", (Not(Exists("ensemble")),), False),
    ("period", (Period("2016-09-02T20:10:00", "2016-09-02T21:10:00"),), False),
    (
        "period within",
        (Period("2016-09-02T20:00:00", "2016-09-02T22:30:00", "within"),),
        False,
    ),
    (
        "period contains",
        (Period("1950-01-01T00:00:00", "1950-02-01T00:00:00", "contains"),),
        True,
    ),
    (
        "nested period",
        (
            Or(
                Term("project", "cmip6"),
                Period("2016-09-02T23:00:00", "2016-09-03T00:00:00"),
            ),
        ),
        False,
    ),
    (
        "time range",
        (Range("time", "2016-09-02T20:10:00", "2016-09-02T21:10:00"),),
        False,
    ),
    ("shape", (Shape(50, 60, 30, 40),), False),
    ("shape within", (Shape(40, 70, 20, 80, "within"),), False),
    ("contains", (Contains("model", "cmorph"),), False),
]


@pytest.mark.usefixtures("cfg")
class TestSolrMemoryEquivalence:
    """The same request gives the same answer in Solr and in memory."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "name,filters,versions", EQUIVALENT, ids=[e[0] for e in EQUIVALENT]
    )
    async def test_same_answer(
        self,
        cfg: ServerConfig,
        memory: MemoryBackend,
        name: str,
        filters: Tuple[Node, ...],
        versions: bool,
    ) -> None:
        solr = make_backend("solr", cfg.solr_url, COLLECTIONS)
        # other tests add user data to Solr, the memory backend has none
        request = SearchRequest(
            filters=(*filters, Not(Exists("user"))),
            fields=("file",),
            facets=("project",),
            rows=1000,
            versions=versions,
        )
        expected = await solr.search(request)
        got = await memory.search(request)
        assert expected.ok, name
        assert got.total == expected.total, name
        assert {d["file"] for d in got.docs} == {d["file"] for d in expected.docs}
        assert got.facets == expected.facets, name

    @pytest.mark.asyncio
    async def test_add_delete_round_trip(self, cfg: ServerConfig) -> None:
        solr = make_backend("solr", cfg.solr_url, COLLECTIONS)
        doc = {
            "file": "/equivalence/test.nc",
            "uri": "/equivalence/test.nc",
            "user": "equivalence-test",
            "variable": ["tas"],
        }
        mine = (Term("user", "equivalence-test"),)
        try:
            assert await solr.add([doc]) == 1
            found = await solr.search(SearchRequest(filters=mine, fields=(SEQ,)))
            assert found.total == 1
            assert isinstance(found.docs[0][SEQ], int)
        finally:
            await solr.delete(mine)
        assert (await solr.search(SearchRequest(filters=mine))).total == 0
        assert solr.list_fields() == cfg.solr_fields


class TestMoreMemory:
    """Edge cases of the memory backend."""

    def test_odd_times(self) -> None:
        assert matches({"time": "[2000 TO 99999]"}, Period("3000", "4000"))
        assert matches({"time": "[-5 TO 1]"}, Period("0", "1"))
        assert not matches({"time": 5}, Period("2000", "2001"))

    @pytest.mark.asyncio
    async def test_sort_missing_last(self, memory: MemoryBackend) -> None:
        response = await memory.search(
            SearchRequest(fields=("ensemble",), sort=(SortKey("ensemble"),), rows=100)
        )
        assert response.docs[-1] == {}
        assert response.docs[0] != {}

    def test_cache_keys(self, memory: MemoryBackend) -> None:
        solr = make_backend("solr", "http://x:1", COLLECTIONS)
        assert solr.cache_key != memory.cache_key
        assert "latest" in solr.cache_key and "files" in memory.cache_key


@pytest.mark.usefixtures("cfg")
class TestSolrIteration:
    """Cursor iteration against Solr."""

    @pytest.mark.asyncio
    async def test_iter_docs_without_sort(
        self, cfg: ServerConfig, memory: MemoryBackend
    ) -> None:
        solr = make_backend("solr", cfg.solr_url, COLLECTIONS)
        request = SearchRequest(
            filters=(Not(Exists("user")),), fields=("file",), rows=7
        )
        from_solr_ = [d["file"] async for d in solr.iter_docs(request)]
        from_memory = [d["file"] async for d in memory.iter_docs(request)]
        assert len(from_solr_) == len(set(from_solr_)) == 71
        assert set(from_solr_) == set(from_memory)


class TestThroughTheApi:
    """Paths through the HTTP API that are new with the search backends."""

    def test_data_search_start(self, test_server: str) -> None:
        url = f"{test_server}/databrowser/data-search/freva/file"
        all_files = requests.get(url, params={"project": "observations"}).text
        later = requests.get(url, params={"project": "observations", "start": 2}).text
        assert later.split() == all_files.split()[2:]

    def test_invalid_facet_name(self, test_server: str) -> None:
        res = requests.get(
            f"{test_server}/databrowser/metadata-search/freva/file",
            params={"facets": "not a field"},
        )
        assert res.status_code == 422

    def test_stac_item_and_paging(self, test_server: str) -> None:
        base = f"{test_server}/stacapi/collections/observations"
        page = requests.get(f"{base}/items", params={"limit": 1}).json()
        first = page["features"][0]["id"]
        item = requests.get(f"{base}/items/{first}")
        assert item.status_code == 200
        assert item.json()["id"] == first
        links = {link["rel"]: link["href"] for link in page["links"]}
        second = requests.get(links["next"]).json()
        second_id = second["features"][0]["id"]
        assert int(second_id) > int(first)
        back = {link["rel"]: link["href"] for link in second["links"]}
        assert requests.get(back["previous"]).json()["features"][0]["id"] == first
