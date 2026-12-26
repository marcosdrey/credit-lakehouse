"""Ask the deployed Genie Agent the questions of semantic/genie.yml and check the answers.

For each question, the rows Genie returns are compared with the reference SQL of the same
file, and so are the numbers and the month written in the text: a right query can still
come with a wrong sentence (0.89% written as 88.7%). Prints Markdown, ready
for docs/evidencias/etapa-5.md.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run python tools/ask_genie.py \
        --agent-id <id> --catalog credit_dev --gold <gold schema>
"""

from __future__ import annotations

import argparse
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal, InvalidOperation

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

from credit_lakehouse.semantic.definitions import genie_source


def cell(value) -> str:
    """Numbers are compared with 2 decimals, text as it is."""
    try:
        return str(round(Decimal(str(value)), 2))
    except InvalidOperation:
        return str(value)


def rows(data) -> list[list[str]]:
    return sorted([cell(v) for v in row] for row in data or [])


def covers(found: list[list[str]], expected: list[list[str]]) -> bool:
    """Same number of rows and every expected value in its row (Genie may add columns)."""
    left = [list(r) for r in found]
    for want in expected:
        match = next((r for r in left if all(v in r for v in want)), None)
        if match is None:
            return False
        left.remove(match)
    return not left


def text_problems(text: str, expected: list[list[str]], month: str) -> list[str]:
    """Every expected number must be in the text (pt-BR format), and no other month as the last."""
    written = [
        Decimal(n.replace(".", "").replace(",", "."))
        for n in re.findall(r"\d{1,3}(?:\.\d{3})+(?:,\d+)?|\d+(?:,\d+)?", text)
    ]
    problems = []
    for value in (v for row in expected for v in row):
        if re.fullmatch(r"-?\d+\.\d\d", value) and not any(
            abs(n - Decimal(value)) <= Decimal("0.05") for n in written
        ):
            problems.append(f"{value} não aparece no texto")
    if month not in text and month_words(month) not in text.lower():
        problems.append(f"o texto não diz o mês {month}")
    return problems


def month_words(month: str) -> str:
    names = (
        "janeiro fevereiro março abril maio junho julho agosto setembro outubro novembro dezembro"
    )
    return f"{names.split()[int(month[5:]) - 1]} de {month[:4]}"


def ask(w: WorkspaceClient, agent: str, warehouse: str, question: dict, month: str) -> dict:
    message = w.genie.start_conversation_and_wait(
        agent, question["pergunta"], timeout=timedelta(minutes=3)
    )
    out = {"pergunta": question["pergunta"], "texto": "", "sql": "", "linhas": []}
    for a in message.attachments or []:
        if a.text and a.text.content:
            out["texto"] += a.text.content.strip() + "\n"
        if a.query:
            out["sql"] = a.query.query
            result = w.genie.get_message_attachment_query_result(
                agent, message.conversation_id, message.message_id, a.attachment_id
            ).statement_response
            out["linhas"] = rows(result.result.data_array if result.result else [])
    reference = w.statement_execution.execute_statement(
        warehouse_id=warehouse, statement=question["sql"], wait_timeout="50s"
    )
    if reference.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"reference SQL failed: {reference.status.error}")
    out["esperado"] = rows(reference.result.data_array)
    out["texto_errado"] = text_problems(out["texto"], out["esperado"], month)
    out["ok"] = covers(out["linhas"], out["esperado"]) and not out["texto_errado"]
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold", required=True)
    args = parser.parse_args()
    w = WorkspaceClient()
    warehouse = next(iter(w.warehouses.list())).id
    questions = genie_source(args.catalog, args.gold)["perguntas"]
    month = w.statement_execution.execute_statement(
        warehouse_id=warehouse,
        statement=f"SELECT max(mes_referencia) FROM {args.catalog}.{args.gold}.carteira_credito",
        wait_timeout="50s",
    ).result.data_array[0][0]
    with ThreadPoolExecutor(2) as pool:
        answers = list(pool.map(lambda q: ask(w, args.agent_id, warehouse, q, month), questions))
    for n, a in enumerate(answers, 1):
        verdict = "sim" if a["ok"] else "NÃO"
        print(f"### {n}. {a['pergunta']}\n\nConfere com a referência: {verdict}")
        if a["texto_errado"]:
            print(f"\nProblemas no texto: {a['texto_errado']}")
        print(f"\n{a['texto']}\n```sql\n{a['sql']}\n```\n")
        print(f"- Genie: `{a['linhas']}`\n- Referência: `{a['esperado']}`\n")
    return 0 if all(a["ok"] for a in answers) else 1


if __name__ == "__main__":
    sys.exit(main())
