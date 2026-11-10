# ADR-0002 — Dados reais da CVM/BCB em vez de dados sintéticos

- Status: Aceita
- Data: 2026-11-28

## Contexto
A primeira versão do projeto usava transações sintéticas com anomalias injetadas. Isso torna a validação circular: o mesmo código cria o erro e o detecta, e nenhum resultado diz algo sobre o mundo real.

## Alternativas
1. Dados sintéticos de pagamentos.
2. Base de CNPJs da Receita Federal — volume alto, pouco ligada a finanças.
3. Informe diário e cadastro de fundos da CVM + CDI do BCB.

## Decisão
Opção 3. Os arquivos são públicos, gratuitos e trazem problemas de produção reais: republicação diária com correções retroativas, mudança de layout, chaves com formatos diferentes entre fontes, cadastro sem histórico, encoding legado e dados pessoais.

Dados sintéticos ficam restritos a **fixtures de teste de falha**, derivadas de amostras reais com falhas injetadas e manifesto de ground truth (BR-FIX). Os números publicados no relatório vêm sempre dos dados reais.

## Consequências
- O pipeline depende de disponibilidade externa: extração com retry, ETag e testes que não acessam a rede (fixtures locais).
- Métricas e divergências encontradas são verificáveis por qualquer pessoa no portal da CVM.
- A fonte pode mudar sem aviso; a detecção de layout por header e o alerta de layout desconhecido passam a ser requisitos.
