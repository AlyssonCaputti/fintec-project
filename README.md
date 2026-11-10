# FinFlow

Lakehouse de dados públicos de fundos de investimento brasileiros (CVM) e do CDI (Banco Central).

Os arquivos da CVM são republicados todos os dias com correções retroativas, mudaram de layout ao longo dos anos e usam formatos de chave diferentes entre fontes. O FinFlow ingere esse histórico de forma incremental e idempotente, registra cada correção, reconcilia patrimônio, cota e fluxos e entrega métricas de mercado.

> Em construção. Fase atual: fundação e extração.

## Requisitos

- Python 3.12
- GNU Make

## Primeiros passos

```bash
make setup      # cria .venv, instala dependências travadas e hooks de pre-commit
make lint       # ruff
make test       # testes sem acesso à rede
make security   # bandit + pip-audit
```

## Documentação

- [Especificação](docs/SPEC.md)
- [Regras de negócio](docs/business_rules.md)
- [Decisões de arquitetura](docs/decisions/)
