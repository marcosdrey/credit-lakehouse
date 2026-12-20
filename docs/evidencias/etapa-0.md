# Evidências da etapa 0

**Pronto quando:** um PR com CI verde faz deploy em dev, e a mesma seed gera os mesmos números.

Coletado em 2026-12-20. Este arquivo é gerado a partir das execuções reais, sem edição dos números.

## 1. PR com CI verde → deploy em dev pelo CD

| Passo | Link | Resultado |
|---|---|---|
| PR #1 (fundação) | https://github.com/marcosdrey/credit-lakehouse/pull/1 | CI verde em [50560805526](https://github.com/marcosdrey/credit-lakehouse/actions/runs/50560805526) (lint, 29 testes, `bundle validate` dev e prod como o service principal) |
| CD do PR #1 | [50560885168](https://github.com/marcosdrey/credit-lakehouse/actions/runs/50560885168) | Deploy em dev OK; job falhou na tarefa `ddl` (`must be owner of table clientes`), corrigido no PR #2 |
| PR #2 (correção do DDL) | https://github.com/marcosdrey/credit-lakehouse/pull/2 | CI verde em [50561260945](https://github.com/marcosdrey/credit-lakehouse/actions/runs/50561260945) |
| CD do PR #2 | [50561329626](https://github.com/marcosdrey/credit-lakehouse/actions/runs/50561329626) | Deploy em dev e job `[dev credit_lakehouse_ci] credit-generator` com `TERMINATED SUCCESS` |

Saída da tarefa `simular` no CD do PR #2 (o relógio continuou do dia anterior):

```
{"simulated_days": 1, "first": "2024-01-02", "last": "2024-01-02"}
{"clientes": 5000, "propostas": 58, "contratos": 30, "parcelas": 1204}
```

## 2. A mesma seed gera os mesmos números

O teste roda o job publicado em dev duas vezes (seed 42, 5 dias) em schemas descartáveis e compara contagem e SHA-256 de cada tabela. Também compara com a simulação em memória.

Comando:

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance -m acceptance -s -v
```

Saída completa:

```
============================= test session starts =============================
platform win32 -- Python 3.13.5, pytest-9.2.0, pluggy-1.7.0 -- C:\Users\marco\OneDrive\Documentos\Claude\credit-lakehouse\.venv\Scripts\python.exe
cachedir: .pytest_cache
rootdir: C:\Users\marco\OneDrive\Documentos\Claude\credit-lakehouse
configfile: pyproject.toml
collecting ... collected 3 items

tests/acceptance/test_etapa_0.py::test_same_seed_generates_same_numbers 
run A: {
 "clientes": {
  "rows": 5000,
  "sha256": "1542dcef321cab00df96fb223c3bf48cd235625188582baa3fe98ee80d36ba29"
 },
 "propostas": {
  "rows": 115,
  "sha256": "1a6cab1729220fad52f8f673665ee189baaa1281e1c6cf0d49018801b7bf135c"
 },
 "contratos": {
  "rows": 57,
  "sha256": "16e252e709d2a545b26e4674698bcb84ff8b43d78d7356ca28e2ba4e4a0f0b19"
 },
 "parcelas": {
  "rows": 2373,
  "sha256": "5671f2244090c099ab7c217ebeefcd3fb4e8878cd13d8a77dbcc774511b6d71d"
 }
}
run B: {
 "clientes": {
  "rows": 5000,
  "sha256": "1542dcef321cab00df96fb223c3bf48cd235625188582baa3fe98ee80d36ba29"
 },
 "propostas": {
  "rows": 115,
  "sha256": "1a6cab1729220fad52f8f673665ee189baaa1281e1c6cf0d49018801b7bf135c"
 },
 "contratos": {
  "rows": 57,
  "sha256": "16e252e709d2a545b26e4674698bcb84ff8b43d78d7356ca28e2ba4e4a0f0b19"
 },
 "parcelas": {
  "rows": 2373,
  "sha256": "5671f2244090c099ab7c217ebeefcd3fb4e8878cd13d8a77dbcc774511b6d71d"
 }
}
PASSED
tests/acceptance/test_etapa_0.py::test_database_matches_in_memory_simulation PASSED
tests/acceptance/test_etapa_0.py::test_last_dev_deploy_came_from_cd_after_green_ci 
CD run: https://github.com/marcosdrey/credit-lakehouse/actions/runs/50561329626
PR #2 CI: ['https://github.com/marcosdrey/credit-lakehouse/actions/runs/50561260945']
PASSED

======================== 3 passed in 131.68s (0:02:11) ========================
```

## 3. Números fixados nos testes unitários

`tests/unit/test_determinism.py` fixa, para seed 42, 300 clientes e 10 dias: 214 propostas, 114 contratos, 4.944 parcelas e o prefixo `7edd3b91cd58d38c` do hash das parcelas. Qualquer mudança nas regras que altere os números quebra o CI.
