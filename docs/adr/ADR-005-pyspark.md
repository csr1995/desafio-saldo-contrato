# ADR-005: PySpark

**Status:** Aceita

## Decisão
PySpark com a API de DataFrame e funções nativas, sem UDF Python.

## Por quê
Sem UDF, o Python só monta o plano; a execução é toda na JVM (Catalyst e Tungsten), com o mesmo
desempenho de Scala. Ganha-se produtividade, é o padrão do Glue e há mais gente para manter.

## Quando Scala seria melhor
UDFs pesadas (cada linha sairia da JVM para o Python) ou necessidade de Dataset tipado em tempo de
compilação. O `scripts/plano_execucao.py` mostra que o plano não tem `BatchEvalPython`/`ArrowEvalPython`
(os nós que indicam UDF Python).
