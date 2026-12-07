# Relatório de Qualidade de Dados: `fin_contabilidade_saldo_contrato`

Lotes analisados: `dt_processamento` 2026-08-20, 2026-08-21 e 2026-08-22.
Os números abaixo são os produzidos pelo próprio pipeline (tabela `lake.silver.dq_metricas`).

## 1. Resumo

| Dia | Recebidos | Aprovados (Silver) | Quarentena | % quarentena |
|---|---:|---:|---:|---:|
| 2026-08-20 | 66.666 | 60.263 | 6.403 | 9,60% |
| 2026-08-21 | 66.666 | 61.392 | 5.274 | 7,91% |
| 2026-08-22 | 66.666 | 61.482 | 5.184 | 7,78% |
| **Total** | **199.998** | **183.137** | **16.861** | **8,43%** |

O valor bruto em quarentena soma **R$ 27,0 milhões** (lançamentos que não entraram no saldo).
Nenhum dia passou do limite de rejeição (20%), então os três lotes foram publicados.

**Conservação comprovada:** em todos os dias e em todas as 46 agências,
`Bronze = Silver + Quarentena`. Nenhuma linha foi perdida ou criada no caminho.

## 2. Como os dados com erro foram tratados (e por quê)

Num teste técnico não há a quem perguntar o que o dado "deveria" ser. Em produção
também não seria papel da engenharia decidir isso sozinha: o dado é regulatório e quem
responde por ele é o produtor (Squad Contábil, owner do contrato). Por isso a política é:

1. **Não corrigir por inferência.** O pipeline não adivinha valor, conta, data ou código
   contábil. Corrigir sem a fonte confirmar seria criar um lançamento contábil que ninguém
   emitiu, e um auditor perguntaria quem autorizou.
2. **Não descartar.** Tudo que viola uma regra vai para `lake.silver.fin_contabilidade_quarentena`,
   com todos os campos originais, **todos** os motivos (`dq_motivos`, uma linha pode violar
   várias regras), o arquivo de origem e o `run_id`. Nada some.
3. **Isolar sem travar o fechamento.** O que está correto segue para o saldo; o que está errado
   fica fora e quantificado. O fechamento das 06:00 não depende de 8% de dado ruim.
4. **Travar quando o lote inteiro é suspeito.** Se a rejeição passar de 20% (configurável), o
   lote não é publicado (circuit breaker). Rejeição alta indica problema sistêmico na origem e
   publicar um saldo com 1/5 dos lançamentos fora seria pior do que atrasar.
5. **Devolver ao produtor e reprocessar.** A quarentena é a lista de pendências para o owner.
   Corrigido na origem, basta reenviar o lote do dia e reexecutar; o pipeline é idempotente
   (seção 5).

## 3. Violações das regras do contrato (bloqueantes)

293 linhas violam mais de uma regra (a maioria delas é duplicidade combinada com outra regra),
por isso a soma por regra é maior que o total da quarentena.

### R05: valor não positivo · 3.989 linhas

- 1.983 com valor zero e 2.006 com valor negativo.
- Exemplo: `25d2dd5d-ff05-5ada-78c5-817105e12922`, POUP / JUROS, valor **-4.032,05**.
- **Por que reprovar:** o contrato diz que estorno é indicado por `flag_estorno = true`, nunca
  por valor negativo. Um negativo com `flag_estorno = false` é ambíguo: pode ser estorno mal
  sinalizado ou erro de sinal. Tratá-lo como estorno inverteria o sinal duas vezes se a
  origem já tiver aplicado a regra. Nenhum estorno do arquivo veio com valor negativo, o que
  reforça que os negativos são erro e não um padrão alternativo de estorno.
- **Valor zero:** não altera saldo, mas viola o contrato e costuma indicar lançamento
  incompleto. Fica na quarentena para não mascarar o problema.
- **Pedido ao produtor:** confirmar se os negativos são estornos e reenviar com valor positivo
  e `flag_estorno = true`.

### R07: COSIF inexistente · 3.309 linhas

- Todas com o mesmo código, `9.9.9.99.9`, que não existe na tabela de domínio.
- Exemplo: `a8c35a5f-3661-00f8-ef0f-9a4489daf06b`, POUP / IOF.
- **Leitura:** um único código "coringa" sugere um valor default ou placeholder do sistema de
  origem quando a classificação não foi resolvida, e não erro de digitação.
- **Por que não reclassificar:** a classificação contábil define em que conta do balanço o
  valor cai. Mapear pelo `tipo_contrato` seria uma decisão contábil, não de engenharia.
- **Pedido ao produtor:** informar a classificação correta ou incluir o código no domínio, se
  ele for válido e a tabela de referência estiver desatualizada.

### R06: data de lançamento posterior ao processamento · 3.257 linhas

- Todas exatamente **2 dias** depois de `dt_processamento` e **todas às 00:00:00**
  (ex.: `44922815-30cc-1415-bdbf-633c944d2520`, lançamento 2026-08-22 00:00 em lote de 2026-08-20).
- **Leitura:** o padrão (só data, sem hora, sempre D+2) indica que o campo recebeu outra data,
  provavelmente de liquidação ou vencimento, e não a data/hora do lançamento.
- **Detalhe técnico importante:** a regra compara *data com data*. Comparar o TIMESTAMP direto
  com a DATE faria o Spark tratar `dt_processamento` como meia-noite e rejeitar quase todo
  lançamento feito no próprio dia. Há teste unitário para isso.
- **Pedido ao produtor:** confirmar a origem do campo e reenviar com a data/hora correta.

### R01: completude · 2.411 linhas

- Todas com `id_conta` vazio. Os demais campos obrigatórios estão preenchidos.
- Exemplo: `419c07f3-840d-e63d-45a4-e538bc9c87a7`, contrato `CTA000014985-CTR1`, sem conta.
- **Daria para recuperar?** Sim, tecnicamente: o `id_contrato` tem o formato
  `<id_conta>-CTRn`, então a conta seria `CTA000014985`. **Não foi feito de propósito.** Essa
  convenção de formato não está no contrato de dados, e uma regra implícita pode deixar de valer
  sem aviso. Em dado regulatório, preencher campo por convenção é imputação. A proposta é
  formalizar a regra com o owner e, se ela for oficial, aplicá-la na Silver de forma explícita
  e auditável (coluna `id_conta_origem = 'DERIVADO_CONTRATO'`).
- **Efeito colateral evitado:** essas 2.411 linhas teriam a mesma chave nula no
  `groupBy(id_conta)`, formando uma partição desbalanceada (skew), maior que qualquer conta real
  do arquivo (a maior tem 154 transações). Isolá-las antes da agregação elimina o problema.

### R03 e R04: `id_transacao` duplicado · 4.188 ocorrências de regra

O arquivo tem 2.736 IDs repetidos (grupos de 2 a 7 ocorrências). **Nenhuma repetição é cópia
idêntica:** o mesmo ID aparece com conta, valor, tipo e até agência diferentes. Ou seja, não
existe "a versão correta" para manter.

| Situação | Regra | Tratamento |
|---|---|---|
| Mesmo ID duas ou mais vezes **no mesmo lote** | R03 (2.377 linhas) | **Todas** as ocorrências vão para quarentena. Ficar com a "primeira" seria escolher arbitrariamente qual lançamento é verdadeiro. |
| ID **já aprovado** (está na Silver) em lote anterior | R04 (1.811 linhas) | A ocorrência nova vai para quarentena. A aprovada já compôs o saldo de um dia fechado e não é desfeita automaticamente. |
| ID que só passou pela **quarentena** antes | nenhuma | Entra normalmente se passar nas demais regras: é a correção reenviada pelo produtor. |

**A garantia que isso dá:** cada `id_transacao` entra no saldo **no máximo uma vez**. Na Silver,
as 183.137 linhas têm 183.137 IDs distintos (há uma consulta de demonstração que prova isso).

**Por que comparar com os aprovados e não com tudo que já chegou.** Uma versão anterior deste
pipeline comparava com a Bronze inteira. O efeito colateral: se o produtor corrigisse um registro
da quarentena e o reenviasse num lote posterior, com o mesmo ID, a correção seria barrada como
duplicada e nunca entraria no saldo. Comparar com os aprovados resolve isso sem abrir mão da
unicidade no saldo. Neste arquivo, 333 IDs que foram para a quarentena num dia entraram num dia
seguinte.

**Limite honesto:** sem um campo da origem que diga "isto é uma correção do registro X", o
pipeline não distingue correção de nova duplicata. A regra garante o essencial (nada entra duas
vezes no saldo) e o pedido ao produtor é um `id_transacao_original` para correções e estornos.

- **Consequência a explicar:** 1.605 transações aprovadas têm o mesmo ID de outra que chegou
  depois. Elas continuam no saldo, porque o dia anterior já estava fechado. Se o produtor disser
  que a primeira estava errada, o caminho é um **estorno na origem**, não apagar o histórico.
- **Determinismo:** o lote D só é comparado com aprovados de lotes anteriores a D (janela
  configurável de 30 dias). Por isso a Silver também é processada em ordem, e reprocessar um dia
  refaz os seguintes (reprocessamento em cascata, numa única execução: docs/01).

### R09 e R10: linha malformada e cópia exata · 0 linhas

- **R09:** linha do arquivo com mais ou menos campos que o contrato. O leitor guarda a linha inteira
  em `_registro_corrompido` e ela vai para a quarentena, em vez de virar dado deslocado de coluna.
- **R10:** cópia idêntica de um registro do mesmo lote (mesmo hash SHA-256 do conteúdo de negócio).
  Reenvio técnico é o caso mais comum de duplicidade em produção: uma ocorrência segue, as cópias
  ficam retidas. Neste arquivo, nenhum dos IDs repetidos é cópia exata; todos são conflitos (R03).

### R02 e R08: tipo inválido e domínio inválido · 0 linhas

Nenhuma ocorrência neste arquivo. As regras existem porque o contrato define tipos e listas de
valores (`tipo_contrato`, `tipo_lancamento`) e a origem real (Parquet) pode mudar. Uma regra que
hoje não pega nada também é um teste de regressão.

## 4. Inconsistências fora das regras do contrato (alertas, não bloqueiam)

São problemas reais, mas o contrato não os define como critério de rejeição. Bloquear por
conta própria seria mudar o contrato sem o owner. Por isso entram como **alerta**: ficam
marcados na linha (`dq_alertas`) e nas métricas, e são levados ao produtor.

| Achado | Volume | Impacto | Tratamento |
|---|---|---|---|
| **A01:** COSIF de um tipo de contrato usado em outro (ex.: tarifa de CC classificada como "Seguros - Prêmios") | ~82% das linhas recebidas | A visão "COSIF por tipo de contrato" mostra combinações sem sentido contábil | A Gold usa o COSIF **informado na transação** (é o dado contábil oficial) e expõe `cosif_compativel_com_contrato` para quem consome |
| **Atributos do contrato variam:** o mesmo `id_contrato` aparece com `tipo_contrato` diferente (28.802 contratos) e agência diferente (32.460) | ~1/3 dos contratos | Um contrato real tem um tipo só. Isso indica dado de exemplo gerado aleatoriamente ou ausência de cadastro mestre | Saldo é calculado por `id_contrato`. Os atributos descritivos são os do lançamento mais recente, e a Gold marca `alerta_tipo_contrato_divergente` |
| **A02:** conta diferente do prefixo do contrato | 0 (fora os 2.411 sem conta) | n/a | Monitorado |
| Mesma conta em várias agências | 37.913 contas | Reconciliação por agência usa a agência **do lançamento** | Documentado como premissa |

O volume do A01 (82%) é alto demais para ser erro pontual. Em produção, a primeira conversa com
o owner seria esta: **ou a tabela de domínio está incompleta, ou a classificação na origem está
errada.** As duas hipóteses mudam a contabilidade.

## 5. Ciclo de vida da quarentena

```
Lote D chega → Silver classifica → Quarentena (status_tratativa = PENDENTE)
                                        │
          Owner recebe relatório (dq_metricas + amostra da quarentena)
                                        │
        ┌───────────────────────────────┼─────────────────────────────┐
  Corrige na origem:              Confirma que é lixo           Confirma regra nova
  reenvia o lote D ou manda       (ex.: valor zero)             (ex.: derivar id_conta)
  a correção num lote novo              │                             │
        │                         status = DESCARTADO        Muda a regra (versionada),
  Reprocessa D até hoje numa      (fica para auditoria)       reprocessa os dias afetados
  execução por camada (--dt_fim)
```

Pontos que tornam isso seguro:
- Reprocessar o dia D sobrescreve apenas as partições de D (`overwritePartitions`), em um único
  commit Iceberg por tabela.
- Como o saldo é acumulado, corrigir D exige recalcular D+1 em diante. Isso é feito numa única
  execução por camada (`--dt_fim`), e não um job por dia. Os jobs avisam
  (`reprocessamento_em_cascata`) quando há dias posteriores a refazer.
- Correção que chega num lote novo, com o mesmo ID, é aceita (o ID nunca foi aprovado).
- O Iceberg mantém os snapshots anteriores: dá para mostrar a um auditor o saldo **como foi
  publicado** e o saldo **após a correção** (time travel).

## 6. Modelo de comunicação ao produtor

> **Assunto:** [DQ] fin_contabilidade_saldo_contrato, lote 2026-08-20: 6.403 registros retidos
>
> Squad Contábil,
>
> O lote de 2026-08-20 foi processado e o saldo publicado com 60.263 lançamentos (90,4%).
> 6.403 lançamentos foram retidos por violar o contrato de dados:
>
> - 2.118 com `id_transacao` repetido no lote (mesmo ID com conteúdo diferente);
> - 1.365 com valor zero ou negativo sem `flag_estorno`;
> - 1.091 com `dt_lancamento` dois dias após o processamento, sempre às 00:00;
> - 1.087 com COSIF `9.9.9.99.9`, inexistente no domínio;
> - 816 sem `id_conta`.
>
> A lista completa está em `silver.fin_contabilidade_quarentena` (filtro `dt_processamento =
> 2026-08-20`). Precisamos da correção na origem para reprocessar o dia. Também pedimos
> validação sobre o uso de COSIF divergente do tipo de contrato em cerca de 82% dos lançamentos.
