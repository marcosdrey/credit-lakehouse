"""Entry point of the ``semantica`` task: metric view first, then the Genie Agent on it.

    credit-semantic --catalog credit_dev --gold-schema gold --warehouse-id <id> \
        --genie-name "Carteira de crédito"

Idempotent: CREATE OR REPLACE for the view; the agent has an id derived from the
environment, so every run after the first updates the same agent.
"""

from __future__ import annotations

import argparse
import json
import sys

from credit_lakehouse.semantic import definitions as S  # noqa: N812


def publish_genie(w, catalog: str, gold: str, warehouse_id: str, display_name: str) -> str:
    from databricks.sdk.common.types.fieldmask import FieldMask
    from databricks.sdk.errors import NotFound
    from databricks.sdk.service.genieagents import GenieAgent, GenieAgentDefinition

    source = S.genie_source(catalog, gold)
    agent_id = S.stable_id("agent", catalog, gold)
    name = f"agents/{agent_id}"
    agent = GenieAgent(
        display_name=display_name,
        description=source["descricao"].strip(),
        warehouse_id=warehouse_id,
        definition=GenieAgentDefinition.from_dict(S.genie_definition(source)),
    )
    try:
        w.genie_agents.get_genie_agent(name)
    except NotFound:
        return w.genie_agents.create_genie_agent(agent, genie_agent_id=agent_id).name
    agent.name = name
    mask = FieldMask(["display_name", "description", "warehouse_id", "definition"])
    return w.genie_agents.update_genie_agent(name, agent, mask).name


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-semantic")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--genie-name", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    spark.sql(S.metric_view_ddl(args.catalog, args.gold_schema))
    agent = publish_genie(
        WorkspaceClient(), args.catalog, args.gold_schema, args.warehouse_id, args.genie_name
    )
    print(json.dumps({"metric_view": S.METRIC_VIEW, "genie_agent": agent}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
