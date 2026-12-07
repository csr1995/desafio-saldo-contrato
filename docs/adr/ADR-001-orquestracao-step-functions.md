# ADR-001: Orquestração com AWS Step Functions

**Status:** Aceita

## Contexto
Três jobs em sequência (Bronze, Silver, Gold), disparados quando o lote chega, com SLA de 1 hora
e fechamento às 06:00. O pipeline precisa: tratar de forma diferente falha de DADOS (não re-tentar)
e falha TÉCNICA (re-tentar uma vez); impedir duas execuções simultâneas; aceitar reprocessamento
manual de um intervalo de datas; e mostrar o que aconteceu em cada execução.

## Decisão
AWS Step Functions (Standard), disparada por EventBridge no marcador `_SUCCESS` do lote, chamando
os jobs com `glue:startJobRun.sync`.

## Alternativas consideradas

| Critério | Step Functions | Glue Workflows | MWAA (Airflow) |
|---|---|---|---|
| Tratamento de erro por tipo (Retry/Catch por `ErrorEquals`) | Sim, declarativo por etapa | Não: só sucesso/falha do gatilho | Sim, em código |
| Lock de concorrência (DynamoDB condicional) | Nativo (`dynamodb:putItem`) | Não | Possível, em código |
| Entrada parametrizada (intervalo de reprocesso) | Sim, JSON da execução | Limitado (run properties) | Sim |
| Integração com outros serviços (SNS, DynamoDB, Lambda) | Mais de 200 serviços, sem código | Só Glue | Via operadores |
| Custo fixo | Zero (paga por transição) | Zero | Ambiente sempre ligado (centenas de US$/mês) |
| Histórico visual por execução | Sim | Sim, mais simples | Sim |

## Por que não Glue Workflows
É a escolha natural quando tudo é Glue e o fluxo é linear. Aqui faltam três coisas que o fechamento
contábil exige: separar falha de dados de falha técnica, o lock de concorrência e a notificação
diferenciada. Com Workflows, isso viraria código dentro dos jobs ou Lambdas extras.

## Por que não MWAA
Faz sentido com dezenas de pipelines e dependências entre domínios (ex.: esperar o fechamento de
outra área). Para um pipeline, o custo fixo e a operação do ambiente não se pagam.

## Consequências
- O controle de fluxo fica em um JSON versionado (`infra/stepfunctions/pipeline_saldo.asl.json`).
- Retry é zero no Glue e controlado só na Step Function, para não multiplicar tentativas.
- A classificação do erro hoje lê o texto da causa (`*LoteRejeitado*`); evolução: status em tabela
  de controle (docs/04, item 16).

## Revisitar quando
Houver mais de cerca de 10 pipelines com dependências entre si (avaliar MWAA), ou a empresa já
operar Airflow como padrão.
