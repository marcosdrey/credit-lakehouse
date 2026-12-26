"""semantic/*.yml turned into the metric view DDL and the Genie Agent definition.

Pure functions (no Spark, no workspace), so the unit tests cover them.
"""

from __future__ import annotations

import uuid
from importlib import resources
from pathlib import Path

import yaml

METRIC_VIEW = "carteira_credito"
GENIE_FILE = "genie.yml"
# Any fixed namespace works: the ids only have to be the same on every run.
NAMESPACE = uuid.UUID("5f0c1f0e-6f0b-4c55-9a53-9b1d7f3c2a10")


def semantic_dir() -> Path:
    """semantic/ shipped inside the wheel, or the repository folder when running locally."""
    packaged = resources.files("credit_lakehouse").joinpath("semantic_yaml")
    if packaged.is_dir():
        return Path(str(packaged))
    return Path(__file__).resolve().parents[3] / "semantic"


def stable_id(*parts: str) -> str:
    """32 hex characters derived from the text: a rerun updates instead of duplicating."""
    return uuid.uuid5(NAMESPACE, "|".join(parts)).hex


def read(name: str, catalog: str, gold: str) -> str:
    text = (semantic_dir() / name).read_text("utf-8")
    return text.replace("{gold}", f"{catalog}.{gold}")


def metric_view_ddl(catalog: str, gold: str) -> str:
    body = read(f"{METRIC_VIEW}.yml", catalog, gold)
    if "$$" in body:
        raise ValueError("the YAML cannot contain $$, the delimiter of the DDL")
    return (
        f"CREATE OR REPLACE VIEW `{catalog}`.`{gold}`.`{METRIC_VIEW}` "
        f"WITH METRICS LANGUAGE YAML AS\n$$\n{body}\n$$"
    )


def genie_source(catalog: str, gold: str) -> dict:
    return yaml.safe_load(read(GENIE_FILE, catalog, gold))


def genie_definition(source: dict) -> dict:
    """The API body. It wants ids on every item and each list sorted by them."""

    def by_id(items: list[dict], reverse: bool = False) -> list[dict]:
        return sorted(items, key=lambda i: i["id"], reverse=reverse)

    questions = source["perguntas"]
    return {
        "config": {
            "sample_questions": by_id(
                [
                    {"id": stable_id("sample", q["pergunta"]), "question": q["pergunta"]}
                    for q in questions
                ]
            )
        },
        "resources": {"tables": [{"identifier": t} for t in sorted(source["fontes"])]},
        "instructions": {
            "text_instruction": {
                "id": stable_id("instruction"),
                "content": source["instrucoes"].strip(),
            },
            "example_question_sqls": by_id(
                [
                    {
                        "id": stable_id("example", e["pergunta"]),
                        "question": e["pergunta"],
                        "sql": e["sql"].strip(),
                    }
                    for e in source["exemplos"]
                ]
            ),
        },
        "benchmarks": {
            "questions": by_id(
                [
                    {
                        "id": stable_id("benchmark", q["pergunta"]),
                        "question": q["pergunta"],
                        # a list, although the API accepts at most one answer
                        "answer": [
                            {
                                "content": q["sql"].strip(),
                                "format": "GENIE_AGENT_BENCHMARK_ANSWER_FORMAT_SQL",
                            }
                        ],
                    }
                    for q in questions
                ],
                reverse=True,
            )
        },
    }
