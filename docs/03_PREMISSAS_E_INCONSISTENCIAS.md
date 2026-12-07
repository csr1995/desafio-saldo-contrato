# Premissas e Inconsistências do Enunciado

Num projeto real, cada item abaixo viraria uma pergunta ao owner do dado antes do
desenvolvimento. Como não havia com quem validar, a decisão tomada está registrada, assim
como o impacto de ela estar errada e o ponto do código onde se muda.

## 1. Inconsistências do enunciado

| # | Onde | O que diz | Problema | Como tratei |
|---|---|---|---|---|
| 1 | 2.2, SLA | "< 1 hora (D+0 22h → D+1 02h)" | O texto diz 1h, mas a janela indicada tem **4h**. E o fechamento é às 06:00, ou seja, há **8h** até o prazo contábil | Dimensionei para concluir em **até 1h** (meta mais exigente). A janela de 4h vira folga para uma reexecução, e as 06:00 são o limite final. Os timeouts dos jobs (45 + 60 + 90 min) somam 3h15, cabem na janela e deixam espaço para uma nova tentativa antes das 06:00 |
| 2 | 2.3 e 6, origem | Contrato: Parquet particionado. Dados: CSV único, tudo como texto | Formatos diferentes (o próprio PDF reconhece isso) | Bronze aceita `--formato_origem csv` (desafio) ou `parquet` (produção). Os dois passam pela mesma tipagem e validação |
| 3 | 2.3, Output Gold | "Saldo consolidado" | Não diz se é o movimento do dia ou o saldo acumulado, nem informa saldo de abertura | Saldo **acumulado** (premissa 2.1) |
| 4 | 2.3, schema | `tipo_lancamento`: DEBITO, CREDITO, TARIFA, JUROS, IOF | Não define o efeito de cada tipo no saldo | Regra de sinal (premissa 2.2) |
| 5 | 2.3, DQ | `dt_lancamento <= dt_processamento` | Compara TIMESTAMP com DATE. Ao pé da letra, rejeita todo lançamento feito depois da meia-noite do próprio dia | Comparação data com data (premissa 2.5) |
| 6 | 2.3, DQ | "id_transacao deve ser único **globalmente**" | Unicidade global contra 15 anos de histórico não é viável no SLA | Janela de 30 dias, configurável (premissa 2.6) |
| 7 | 2.3, Gold | "Classificação contábil COSIF por tipo de contrato" | O domínio COSIF já associa um tipo de contrato a cada código, e cerca de 82% das transações usam COSIF de outro tipo | Uso o COSIF da transação e exponho a compatibilidade (premissa 2.7) |
| 8 | 2.2, retenção | "5 anos (hot) + 10 anos (cold)" | 10 anos no total, ou 15? | Interpretei como 15 (5 + 10). Lifecycle em `infra/terraform/main.tf` |
| 9 | 5, prazo | "5 dias úteis a partir do recebimento" | O e-mail fixa 08/12/2026 | Segui a data do e-mail |
| 10 | 3, catálogo | "Utilizar Glue Data Catalog" + demonstração local | O Glue Catalog não roda local | Mesmo nome de catálogo (`lake`) nos dois ambientes: GlueCatalog na AWS e HadoopCatalog local. O SQL dos jobs é idêntico |
| 11 | 2.3, Iceberg V3 | "Todo o dado deve ser escrito com Iceberg V3" | Exige Glue 5.1 (Iceberg 1.10). **O Athena ainda não lê tabelas V3** | Usei V3 como pedido e registrei o trade-off no docs/01 |

## 2. Premissas de negócio

### 2.1 Saldo acumulado com abertura zero
`saldo_final(D) = saldo_final(D-1) + movimento_liquido(D)`. No primeiro dia da série não existe
snapshot anterior, então o saldo de abertura é **zero**. Por isso os saldos do exemplo saem
negativos: só há três dias de movimento e os débitos dominam.
**Em produção:** a carga inicial viria de um snapshot de saldos do sistema legado, carregado
como `dt_referencia = D0 - 1`. O job Gold não precisa mudar.

### 2.2 Regra de sinal (`config.py`)

| tipo_lancamento | Efeito no saldo do contrato |
|---|---|
| CREDITO | + |
| DEBITO, TARIFA, IOF | − |
| JUROS em POUP, CDB, LCI | + (rendimento do investimento) |
| JUROS em CC, CONSORCIO, SEGURO | − (encargo) |
| `flag_estorno = true` | inverte o sinal do tipo |

A visão é a do **saldo do cliente no contrato**, não a das partidas dobradas do banco. Na
contabilidade do banco, cada lançamento tem débito e crédito, e o efeito depende da natureza da
conta COSIF (ativo, passivo, receita). Esse modelo exigiria um plano de contas completo, que o
domínio de 8 códigos não traz. Se a regra mudar, é um diff no `config.py` coberto pelo teste
`test_regra_de_sinal`.

### 2.3 Estorno
Um estorno é um lançamento novo, com `id_transacao` próprio e o mesmo tipo do lançamento
original, que inverte o efeito. O original não é apagado nem alterado. O arquivo não traz a
referência ao lançamento estornado. Em produção, eu pediria esse campo (`id_transacao_original`)
para conseguir conciliar estornos.

### 2.4 Atributos do contrato
Saldo é calculado por `id_contrato`. Como `tipo_contrato` e `cod_agencia` variam para o mesmo
contrato no arquivo (docs/02, seção 4), os atributos da Gold são os do **lançamento mais
recente do dia** (desempate por `id_transacao`, para ser determinístico). A divergência fica
marcada em `alerta_tipo_contrato_divergente`. Em produção esses atributos viriam de uma
dimensão de contratos (cadastro mestre), não das transações.

### 2.5 Datas e timezone
A sessão Spark roda com `America/Sao_Paulo`. Sem isso, `to_date(dt_lancamento)` dependeria do
timezone do cluster (UTC no Glue), e um lançamento às 22h BRT cairia no dia seguinte.

### 2.6 Unicidade
- **No lote:** todas as ocorrências de um ID repetido vão para quarentena.
- **Histórica:** compara com os IDs **aprovados** (Silver) nos 30 dias anteriores a D. Um ID que só
  passou pela quarentena pode entrar depois, como correção. Garantia: cada `id_transacao` entra no
  saldo no máximo uma vez.
- Comparar só com dias anteriores, e não posteriores, garante que reprocessar um dia antigo dá
  sempre o mesmo resultado; por isso a Silver é processada em ordem.
- O trade-off da janela e a alternativa para unicidade realmente global estão no docs/04.

### 2.7 Classificação COSIF
A Gold agrupa por `tipo_contrato` **da transação** e `cod_cosif` **da transação**, com
descrição, natureza e `cosif_compativel_com_contrato`. Usar o tipo associado ao código no
domínio, no lugar do COSIF informado, seria reclassificar a contabilidade.

### 2.8 Reconciliação por agência
- Créditos e débitos usam o **valor assinado** (estorno de crédito conta como débito).
- A agência é a do lançamento.
- A tabela também mostra a conservação `qtd_bronze = qtd_silver + qtd_quarentena` por agência e
  o valor retido em quarentena, para que a área contábil veja o que ficou de fora do fechamento.

### 2.9 Lote completo por dia
Cada lote de `dt_processamento` traz o dia inteiro. É o que torna correta a idempotência por
sobrescrita da partição: reprocessar D substitui D. Complemento solto de um dia já recebido não é
suportado e precisa vir como reenvio do lote completo (ou como lançamento num lote novo).
