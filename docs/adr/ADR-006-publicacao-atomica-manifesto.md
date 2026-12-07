# ADR-006: Publicação atômica por manifesto de snapshots

**Status:** Aceita. Evolução: Write-Audit-Publish com branches do Iceberg.

## Contexto
A Gold tem 4 tabelas. O Iceberg faz commit atômico por tabela, não entre tabelas: se o job cair
entre a 2ª e a 3ª escrita, ou se alguém ler durante um reprocessamento, verá saldo novo com
reconciliação antiga.

## Decisão
1. Todas as checagens de integridade rodam ANTES da primeira escrita.
2. As 4 tabelas são gravadas.
3. Por último, uma linha por data é ACRESCENTADA em `gold.controle_publicacao`, com o snapshot
   Iceberg de cada tabela naquele momento.
4. O consumidor lê a última linha da data e consulta cada tabela com `VERSION AS OF <snapshot>`.

Se o job cair antes do passo 3, nenhuma publicação nova existe e o consumidor segue lendo a versão
anterior, consistente. Reprocessar não afeta quem está lendo. O manifesto também é o registro de
auditoria de "o que foi publicado, quando e por qual execução".

## Alternativa: Write-Audit-Publish com branches do Iceberg
Gravar num branch, auditar e fazer fast-forward para `main`. É o padrão mais elegante, mas o
fast-forward ainda é por tabela, e o consumidor precisaria saber dos branches. O manifesto resolve a
atomicidade de leitura hoje, com código simples e testável; WAP entra na evolução (docs/04).

## Consequências
- Consumidor que lê direto a tabela (sem o manifesto) continua sujeito à janela entre commits:
  a regra de consumo precisa estar documentada (ou exposta por uma visão).
- Nos testes locais com Parquet, os snapshots vêm nulos; o caminho Iceberg roda no Docker.
