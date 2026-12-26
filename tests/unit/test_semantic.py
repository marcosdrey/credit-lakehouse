"""Semantic layer: the YAML files, the DDL and the Genie definition (no workspace)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml
from databricks.sdk.service.genieagents import GenieAgentDefinition

from credit_lakehouse.semantic import definitions as S  # noqa: N812

ROOT = Path(__file__).resolve().parents[2]
VIEW = yaml.safe_load(S.read("carteira_credito.yml", "cat", "ouro"))
MEASURES = {m["name"]: m for m in VIEW["measures"]}
FIELDS = {f["name"] for f in VIEW["fields"]}


def test_ddl_points_every_source_at_the_environment():
    ddl = S.metric_view_ddl("cat", "ouro")
    assert ddl.startswith("CREATE OR REPLACE VIEW `cat`.`ouro`.`carteira_credito` WITH METRICS")
    assert "{gold}" not in ddl and ddl.count("$$") == 2
    assert {VIEW["source"], *(j["source"] for j in VIEW["joins"])} == {
        "cat.ouro.fct_carteira_mensal",
        "cat.ouro.dim_produto",
        "cat.ouro.dim_safra",
        "cat.ouro.parametros_risco",
    }


def test_no_yaml_key_was_read_as_a_boolean():
    """An unquoted ``on:`` is the boolean True in YAML 1.1."""
    assert all("on" in j for j in VIEW["joins"])


def test_every_field_and_measure_is_documented():
    for item in (*VIEW["fields"], *VIEW["measures"]):
        assert item["comment"].strip() and item["display_name"].strip(), item["name"]


def test_balances_never_add_up_across_months():
    for name, m in MEASURES.items():
        if "MEASURE(" in m["expr"]:
            continue  # composed of measures that already have the window
        assert m["window"] == [
            {"order": "data_referencia", "range": "current", "semiadditive": "last"}
        ], name


def test_genie_definition_is_stable_sorted_and_only_uses_the_metric_view():
    source = S.genie_source("cat", "ouro")
    d = S.genie_definition(source)
    assert d == S.genie_definition(S.genie_source("cat", "ouro"))
    assert d["resources"]["tables"] == [{"identifier": "cat.ouro.carteira_credito"}]
    samples = [q["id"] for q in d["config"]["sample_questions"]]
    benchmarks = [q["id"] for q in d["benchmarks"]["questions"]]
    assert len(samples) == len(benchmarks) == 5
    assert samples == sorted(samples) and benchmarks == sorted(benchmarks, reverse=True)
    examples = d["instructions"]["example_question_sqls"]
    ids = [*samples, *benchmarks, *(e["id"] for e in examples)]
    assert len(set(ids)) == len(ids) and all(re.fullmatch(r"[0-9a-f]{32}", i) for i in ids)
    # the benchmark must not repeat what the examples already teach
    assert not {e["question"] for e in examples} & {
        q["question"] for q in d["benchmarks"]["questions"]
    }
    assert "{gold}" not in json.dumps(d)


def test_the_sdk_reads_back_the_whole_genie_definition():
    # the job builds the SDK object from this dict: a wrong shape only failed there
    d = S.genie_definition(S.genie_source("c", "g"))
    assert GenieAgentDefinition.from_dict(d).as_dict() == d


def test_genie_sql_only_uses_measures_that_exist():
    source = S.genie_source("cat", "ouro")
    for item in (*source["exemplos"], *source["perguntas"]):
        used = re.findall(r"MEASURE\((\w+)\)", item["sql"])
        assert used and set(used) <= set(MEASURES), item["pergunta"]


def test_environments_get_different_agents():
    assert S.stable_id("agent", "credit_dev", "gold") != S.stable_id("agent", "credit_prod", "gold")


def test_dashboard_only_uses_the_metric_view():
    text = (ROOT / "resources" / "carteira.dashboard.yml").read_text("utf-8")
    body = yaml.safe_load(text)["resources"]["dashboards"]["carteira"]["serialized_dashboard"]
    (dataset,) = body["datasets"]
    assert dataset["asset_name"].endswith(f".{S.METRIC_VIEW}") and "queryLines" not in dataset
    used = set()
    for item in body["pages"][0]["layout"]:
        widget = item["widget"]
        names = set()
        for q in widget["queries"]:
            assert q["query"]["datasetName"] == dataset["name"]
            for f in q["query"]["fields"]:
                names.add(f["name"])
                measure = re.fullmatch(r"MEASURE\(`(\w+)`\)", f["expression"])
                if measure:
                    assert measure[1] in MEASURES
                    used.add(measure[1])
                else:
                    assert f["expression"].strip("`") in FIELDS
        shown = set(re.findall(r"'fieldName': '([^']+)'", str(widget["spec"])))
        assert shown <= names, widget["name"]
    assert {"saldo_devedor", "pct_over90", "provisao_estimada"} <= used
