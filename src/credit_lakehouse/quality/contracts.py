"""Data contracts (``contracts/*.yml``) turned into SQL checks.

Every check is one SQL statement that returns a single number: how many rows (or
groups) break it. Zero means it passed. Being plain SQL, the same checks run inside the
job (``testes_qualidade`` task, through Spark) and in ``tests/data_quality`` (through
the SQL warehouse), with no code specific to a product: the rules come from the YAML.

Checks of each contract:
- ``schema``: every declared column exists with the declared type;
- ``nao_vazia``: the table has rows, once the condition ``nao_vazia_se`` of the contract
  holds (default: always). A brand-new environment with no closed month yet has
  legitimately empty products;
- ``chave_unica``: the key does not repeat (no duplicates after a repair);
- ``obrigatorias``: required columns are never null;
- each rule: ``expressao`` (row level, counts the rows where it is not true) or ``sql``
  (free query that already returns the number of violations).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from importlib import resources
from pathlib import Path

import yaml


@dataclass(frozen=True)
class ContractColumn:
    nome: str
    tipo: str
    obrigatoria: bool
    descricao: str


@dataclass(frozen=True)
class Rule:
    nome: str
    descricao: str
    expressao: str | None = None
    sql: str | None = None


@dataclass(frozen=True)
class Contract:
    produto: str
    versao: str
    dono: str
    descricao: str
    frequencia: str
    chave: tuple[str, ...]
    colunas: tuple[ContractColumn, ...]
    regras: tuple[Rule, ...]
    nao_vazia_se: str = "true"


@dataclass(frozen=True)
class Check:
    contrato: str
    nome: str
    sql: str


@dataclass(frozen=True)
class CheckResult:
    contrato: str
    nome: str
    violacoes: int

    @property
    def passou(self) -> bool:
        return self.violacoes == 0


def default_contracts_dir() -> Path:
    """contracts/ shipped inside the wheel, or the repository folder when running locally."""
    packaged = resources.files("credit_lakehouse").joinpath("contracts")
    if packaged.is_dir():
        return Path(str(packaged))
    return Path(__file__).resolve().parents[3] / "contracts"


def parse_contract(data: dict) -> Contract:
    rules = []
    for r in data.get("regras", []):
        if bool(r.get("expressao")) == bool(r.get("sql")):
            raise ValueError(f"{data['produto']}.{r['nome']}: use expressao or sql, not both")
        rules.append(Rule(r["nome"], r["descricao"], r.get("expressao"), r.get("sql")))
    return Contract(
        produto=data["produto"],
        versao=str(data["versao"]),
        dono=data["dono"],
        descricao=data["descricao"].strip(),
        frequencia=data["frequencia"],
        chave=tuple(data["chave"]),
        colunas=tuple(
            ContractColumn(c["nome"], c["tipo"], bool(c["obrigatoria"]), c["descricao"])
            for c in data["colunas"]
        ),
        regras=tuple(rules),
        nao_vazia_se=str(data.get("nao_vazia_se", "true")).strip(),
    )


def load_contracts(folder: Path | None = None) -> list[Contract]:
    folder = folder or default_contracts_dir()
    files = sorted(Path(folder).glob("*.yml"))
    if not files:
        raise FileNotFoundError(f"no contract in {folder}")
    return [parse_contract(yaml.safe_load(f.read_text(encoding="utf-8"))) for f in files]


def _q(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def checks_for(contract: Contract, catalog: str, schema: str) -> list[Check]:
    gold = f"{_q(catalog)}.{_q(schema)}"
    table = f"{gold}.{_q(contract.produto)}"
    name = contract.produto
    expected = ", ".join(
        f"('{c.nome}', '{c.tipo.lower().replace(' ', '')}')" for c in contract.colunas
    )
    out = [
        Check(
            name,
            "schema",
            f"SELECT count(*) FROM (VALUES {expected}) AS e(nome, tipo) "
            f"LEFT ANTI JOIN {_q(catalog)}.information_schema.columns AS c "
            f"ON c.table_schema = '{schema}' AND c.table_name = '{contract.produto}' "
            "AND c.column_name = e.nome "
            "AND replace(lower(c.full_data_type), ' ', '') = e.tipo",
        ),
        Check(
            name,
            "nao_vazia",
            f"SELECT CASE WHEN count(*) = 0 AND ({contract.nao_vazia_se.replace('{gold}', gold)}) "
            f"THEN 1 ELSE 0 END FROM {table}",
        ),
        Check(
            name,
            "chave_unica",
            f"SELECT count(*) FROM (SELECT {', '.join(_q(k) for k in contract.chave)} "
            f"FROM {table} GROUP BY ALL HAVING count(*) > 1)",
        ),
    ]
    required = [c.nome for c in contract.colunas if c.obrigatoria]
    if required:
        nulls = " OR ".join(f"{_q(c)} IS NULL" for c in required)
        out.append(Check(name, "obrigatorias", f"SELECT count(*) FROM {table} WHERE {nulls}"))
    for rule in contract.regras:
        if rule.expressao:
            sql = f"SELECT count(*) FROM {table} WHERE NOT coalesce({rule.expressao}, false)"
        else:
            sql = rule.sql.replace("{gold}", gold).strip()
        out.append(Check(name, rule.nome, sql))
    return out


def run_checks(
    execute: Callable[[str], int], contracts: list[Contract], catalog: str, schema: str
) -> list[CheckResult]:
    """Run every check with ``execute`` (SQL -> the single number it returns)."""
    results = []
    for contract in contracts:
        for check in checks_for(contract, catalog, schema):
            results.append(CheckResult(check.contrato, check.nome, int(execute(check.sql))))
    return results
