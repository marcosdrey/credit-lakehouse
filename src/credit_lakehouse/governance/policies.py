"""Unity Catalog governance of the project, as SQL built by pure functions.

Who sees what (ADR 0010):

- ``engenharia`` (account group): reads and writes everything in dev, sees PII.
- ``analistas`` (account group): reads only the Gold, PII masked, only the branches
  mapped to it in ``governanca.acesso_agencia``.
- the identity that runs the job (the deployer, or the CI service principal): sees
  every branch, because the pipeline and gold_incremental read ``dim_cliente`` to build
  the facts. It is **not** in ``engenharia``, so it reads CPF and income masked; that is
  how the acceptance test proves the mask from outside the group.

Three mechanisms, one per layer:

1. ``gold.dim_cliente`` (what people query): column masks on ``cpf_cnpj`` and
   ``renda_mensal`` and a row filter on ``agencia``, declared in the pipeline
   definition (pipelines/gold.py), the only way the docs allow for a pipeline table.
2. Bronze and Silver: an ABAC policy per PII kind, on the schema, that masks every
   column carrying the governed tag ``pii`` (values ``cpf`` and ``renda``). The job
   identity is in ``EXCEPT``: a pipeline whose owner is masked would store masked
   data for good.
3. Tags ``pii`` on every CPF and income column of the three layers (discovery, and the
   input of the ABAC policies).

Everything here is idempotent (``CREATE OR REPLACE``, ``IF NOT EXISTS``, MERGE), so the
``governanca`` job task can run every day.

Docs: https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/
      https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policies
      https://docs.databricks.com/aws/en/database-objects/tags
"""

from __future__ import annotations

from dataclasses import dataclass

ENGINEERING = "engenharia"
ANALYSTS = "analistas"
PII_TAG = "pii"
ALL_BRANCHES = "*"

ACCESS_TABLE = "acesso_agencia"
MASK_CPF = "mascara_cpf_cnpj"
MASK_INCOME = "mascara_renda"
ROW_FILTER = "filtro_agencia"


@dataclass(frozen=True)
class PiiColumn:
    column: str
    tag_value: str
    mask: str
    # Only columns of exactly these types get the tag: an ABAC mask must return the
    # column type, and a tagged column of another type would break every query.
    types: tuple[str, ...]


PII_COLUMNS: tuple[PiiColumn, ...] = (
    PiiColumn("cpf_cnpj", "cpf", MASK_CPF, ("string", "varchar(18)")),
    PiiColumn("renda_mensal", "renda", MASK_INCOME, ("decimal(14,2)",)),
)

# Branch access kept in the repository (origem = 'codigo'). The job identity gets
# '*' at run time (it is not known here). Rows with another origem (for example the
# acceptance test's) are never touched by the task.
ACCESS_ROWS: tuple[tuple[str, str, str], ...] = (
    (ENGINEERING, ALL_BRANCHES, "Engineering sees every branch"),
    (ANALYSTS, "0001", "Analysts of the pilot: branches 0001 and 0002 only"),
    (ANALYSTS, "0002", "Analysts of the pilot: branches 0001 and 0002 only"),
)


def q(*parts: str) -> str:
    """Quoted, dotted identifier: q('c', 's', 't') -> `c`.`s`.`t`."""
    return ".".join(f"`{p.replace('`', '``')}`" for p in parts)


def lit(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


# --- branch mapping -----------------------------------------------------------------------


def access_table_ddl(catalog: str, schema: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {q(catalog, schema, ACCESS_TABLE)} ("
        "principal STRING NOT NULL COMMENT 'User name, service principal application id "
        "or account group name', "
        "agencia STRING NOT NULL COMMENT 'Branch code (4 digits) or * for every branch', "
        "origem STRING NOT NULL COMMENT 'codigo (kept by the governanca task) or another "
        "source, never touched by the task', "
        "comentario STRING COMMENT 'Why this access exists') "
        "COMMENT 'Which principal sees which branch in gold.dim_cliente (row filter). "
        "Rows of a user take precedence over the rows of their groups'"
    )


def access_rows_merge(catalog: str, schema: str, job_identity: str) -> str:
    """MERGE the repository rows (plus '*' for the job identity); drop stale code rows."""
    rows = [*ACCESS_ROWS, (job_identity, ALL_BRANCHES, "Job identity: builds the facts")]
    values = ", ".join(f"({lit(p)}, {lit(a)}, {lit(c)})" for p, a, c in rows)
    return (
        f"MERGE INTO {q(catalog, schema, ACCESS_TABLE)} AS t "
        f"USING (SELECT * FROM VALUES {values} AS v(principal, agencia, comentario)) AS s "
        "ON t.principal = s.principal AND t.agencia = s.agencia AND t.origem = 'codigo' "
        "WHEN MATCHED AND NOT (t.comentario <=> s.comentario) "
        "THEN UPDATE SET comentario = s.comentario "
        "WHEN NOT MATCHED THEN INSERT (principal, agencia, origem, comentario) "
        "VALUES (s.principal, s.agencia, 'codigo', s.comentario) "
        "WHEN NOT MATCHED BY SOURCE AND t.origem = 'codigo' THEN DELETE"
    )


# --- functions ----------------------------------------------------------------------------


def mask_cpf_function(catalog: str, schema: str) -> str:
    """CPF/CNPJ: open for engenharia; everyone else sees only the last two digits."""
    return (
        f"CREATE OR REPLACE FUNCTION {q(catalog, schema, MASK_CPF)}(valor STRING) "
        "RETURNS STRING "
        "COMMENT 'Column mask: CPF/CNPJ open only to the engenharia group' "
        f"RETURN CASE WHEN is_account_group_member({lit(ENGINEERING)}) THEN valor "
        "WHEN valor IS NULL THEN NULL "
        "ELSE concat(repeat('*', greatest(length(valor) - 2, 0)), right(valor, 2)) END"
    )


def mask_income_function(catalog: str, schema: str) -> str:
    """Income: open for engenharia; NULL for everyone else (no bucket that could leak)."""
    return (
        f"CREATE OR REPLACE FUNCTION {q(catalog, schema, MASK_INCOME)}(valor DECIMAL(14,2)) "
        "RETURNS DECIMAL(14,2) "
        "COMMENT 'Column mask: income open only to the engenharia group' "
        f"RETURN CASE WHEN is_account_group_member({lit(ENGINEERING)}) THEN valor "
        "ELSE CAST(NULL AS DECIMAL(14,2)) END"
    )


def row_filter_function(catalog: str, schema: str) -> str:
    """Branch filter over the mapping table.

    The parameter is ``agencia_linha`` and not ``agencia`` on purpose: inside the
    subquery an unqualified ``agencia`` resolves to the mapping table's own column,
    and the filter silently lets every row through (seen in the probe, 2026-12-20).
    """
    t = q(catalog, schema, ACCESS_TABLE)
    return (
        f"CREATE OR REPLACE FUNCTION {q(catalog, schema, ROW_FILTER)}(agencia_linha STRING) "
        "RETURNS BOOLEAN "
        "COMMENT 'Row filter: the branches mapped to the user, or else to their groups' "
        f"RETURN CASE WHEN EXISTS (SELECT 1 FROM {t} u WHERE u.principal = current_user()) "
        f"THEN EXISTS (SELECT 1 FROM {t} u WHERE u.principal = current_user() "
        f"AND u.agencia IN ({lit(ALL_BRANCHES)}, agencia_linha)) "
        f"ELSE EXISTS (SELECT 1 FROM {t} g WHERE is_account_group_member(g.principal) "
        f"AND g.agencia IN ({lit(ALL_BRANCHES)}, agencia_linha)) END"
    )


def function_name(catalog: str, schema: str, name: str) -> str:
    """Unquoted three-part name, as the pipeline MASK / ROW FILTER clauses take it."""
    return f"{catalog}.{schema}.{name}"


# --- tags and ABAC ------------------------------------------------------------------------


def tag_statement(catalog: str, schema: str, table: str, pii: PiiColumn) -> str:
    return (
        f"ALTER TABLE {q(catalog, schema, table)} ALTER COLUMN {q(pii.column)} "
        f"SET TAGS ({lit(PII_TAG)} = {lit(pii.tag_value)})"
    )


def pii_columns_query(catalog: str, schemas: list[str]) -> str:
    """(schema, table, column, type) of every candidate PII column, internal tables out."""
    listed = ", ".join(lit(s) for s in schemas)
    names = ", ".join(lit(p.column) for p in PII_COLUMNS)
    return (
        "SELECT table_schema, table_name, column_name, lower(full_data_type) "
        f"FROM {q(catalog, 'information_schema', 'columns')} "
        f"WHERE table_schema IN ({listed}) AND column_name IN ({names}) "
        "AND table_name NOT LIKE '\\\\_\\\\_%' ORDER BY 1, 2, 3"
    )


def taggable(column: str, data_type: str) -> PiiColumn | None:
    for pii in PII_COLUMNS:
        if pii.column == column and data_type in pii.types:
            return pii
    return None


def abac_policy(
    catalog: str, schema: str, governance_schema: str, pii: PiiColumn, job_identity: str
) -> str:
    """Mask every column tagged pii=<value> in the schema, except for who must see it."""
    return (
        f"CREATE OR REPLACE POLICY {q('mascara_pii_' + pii.tag_value)} "
        f"ON SCHEMA {q(catalog, schema)} "
        f"COMMENT {lit(f'Masks every column tagged {PII_TAG}={pii.tag_value} (ADR 0010)')} "
        f"COLUMN MASK {q(catalog, governance_schema, pii.mask)} "
        f"TO `account users` EXCEPT {q(ENGINEERING)}, {q(job_identity)} "
        f"FOR TABLES MATCH COLUMNS has_tag_value({lit(PII_TAG)}, {lit(pii.tag_value)}) "
        "AS c ON COLUMN c"
    )
