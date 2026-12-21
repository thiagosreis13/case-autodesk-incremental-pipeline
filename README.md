# Estudo de caso: pipeline incremental de API REST para SQL Server

Reestruturação, em produção, de um pipeline que extrai formulários de inspeção de qualidade de **mais de 1.000 obras** da API do **Autodesk Construction Cloud (ACC)** e os grava num Data Mart em **SQL Server**, consumido por painéis no Qlik Sense.

> **Sobre este repositório:** é um estudo de caso de um projeto real. O código-fonte é propriedade do cliente e **não é publicado**. Nomes, servidores, identificadores e dados foram removidos ou anonimizados.

---

## Resultado

| Indicador | Antes | Depois |
|---|---|---|
| Duração da execução diária | **5h a 6h30** (quando terminava) | **10 a 17 minutos** |
| Execuções com sucesso | **2 de 14** | **100%** desde a implantação |
| Falha de rede ou da API | Derrubava a execução inteira | Absorvida com retentativas, sem perder a carga |
| Qualidade dos dados | Registros duplicados e texto truncado | Deduplicação e tipagem explícita |

**Antes:** a pipeline antiga, com extração completa a cada execução. A maioria falhava ou estourava o limite de 7h.

![Execuções da pipeline antiga](docs/img/antes.png)

**Depois:** a pipeline nova, com carga incremental.

![Execuções da pipeline nova](docs/img/depois.png)

---

## O problema

O processo original extraía **todos** os formulários de **todas** as obras a cada execução (carga completa), sem controle de estado:

- Cada execução levava horas e reprocessava dados que não tinham mudado.
- Um único timeout da API derrubava a execução inteira, e **nada** era carregado.
- A paginação da API devolvia versões repetidas do mesmo formulário, gerando duplicidade.
- A gravação em lote truncava campos de texto.

---

## Arquitetura

```mermaid
flowchart LR
    SCH["Azure DevOps Pipelines<br/>agente self-hosted"]
    API["API REST<br/>Autodesk Construction Cloud<br/>(OAuth 2.0)"]
    CTRL[("CTRL_EXTRACAO<br/>marca d'água")]
    PY["Extrator Python<br/>--modo incremental | reconciliar | full"]
    STG[("Staging<br/>tabelas temporárias")]
    DM[("Data Mart SQL Server<br/>tabelas V2 com PK e índices")]
    QLIK["Qlik Sense"]

    SCH -->|seg a sáb: incremental<br/>domingo: reconciliação| PY
    CTRL -->|última carga com sucesso| PY
    API -->|updatedAfter| PY
    PY -->|carga em lote| STG --> DM
    PY -->|registra execução| CTRL
    DM --> QLIK
```

---

## O que foi feito

### 1. Carga incremental com controle de estado
Uma tabela de controle guarda, para cada processo, o momento da **última execução com sucesso** (a marca d'água). Cada execução pede à API só o que mudou desde então (`updatedAfter`).

```sql
CREATE TABLE dbo.CTRL_EXTRACAO (
    processo                 NVARCHAR(100) NOT NULL PRIMARY KEY,
    ultima_execucao_sucesso  DATETIME2     NOT NULL,
    atualizado_em            DATETIME2     NOT NULL
);
```

A marca d'água só avança quando a execução **termina com sucesso**. Se algo falhar, a próxima execução busca de novo o mesmo intervalo, e nada se perde.

### 2. Três modos de execução

```
usage: main_v4.py [-h] [--modo {incremental,reconciliar,full}] [--teste]

  --modo {incremental,reconciliar,full}
              incremental (diário), reconciliar (semanal) ou full (pontual).
  --teste     Executa tudo sem gravar nada no banco.
```

| Modo | Quando | O que faz |
|---|---|---|
| `incremental` | Segunda a sábado | Busca só o que mudou desde a última carga com sucesso |
| `reconciliar` | Domingo | Compara as contagens da origem com as do destino, por obra, e recarrega só as obras com diferença |
| `full` | Sob demanda | Carga completa, para recuperação |
| `--teste` | Desenvolvimento | Roda o fluxo inteiro **sem gravar** no banco (dry-run) |

### 3. Resiliência e tolerância a falhas
- **Cliente HTTP** com timeout e retentativa com espera, e tratamento específico para:
  - `401`: renova o token OAuth 2.0 (3-legged) e repete a chamada;
  - `429` (limite de requisições): aguarda e tenta de novo;
  - `5xx`: retentativa com espera.
- **Gravação transacional por obra:** uma falha afeta só aquela obra, não a carga inteira.
- **Retentativa automática** em erros transitórios do SQL Server.
- **Parada controlada** depois de N erros seguidos, para não gravar dados inconsistentes.
- **Trava de execução concorrente** no banco (`sp_getapplock`): duas execuções nunca gravam ao mesmo tempo.

### 4. Performance e qualidade de dados
- Carga em lote com `pyodbc` (`fast_executemany`) em **tabelas temporárias de staging**, com tipagem explícita (`setinputsizes`), o que eliminou o truncamento de texto.
- **Deduplicação** das versões dos formulários durante a paginação, mantendo a mais recente.
- **Novas tabelas (V2)** com chave primária e índices, criadas **ao lado** das tabelas de produção. A migração foi feita em paralelo, com backup e uma trava no código contra escrita nas tabelas antigas.

### 5. Entrega e operação
- Código versionado no Git e entregue por **Pull Request** no Azure DevOps, sem quebrar a versão em produção.
- **Duas pipelines** no Azure DevOps (agente self-hosted), parametrizadas pela variável `MODO`:
  - **Incremental:** segunda a sábado, às 04:00;
  - **Reconciliação:** domingo.
- A pipeline antiga foi **desativada só depois** da validação da nova em produção.

---

## Execução real (log anonimizado)

**Incremental:** das 1.051 obras verificadas, só 1 tinha alterações, e só ela foi regravada. Os avisos de `429` mostram a API limitando as requisições e o pipeline aguardando, sem falhar.

```
[04:00:25] Início | processo=FORMS_ACC_V2 | MODO=incremental | MODO_TESTE=False
[04:00:35] 1051 obras encontradas.
[04:00:36] Última execução com sucesso: 2026-12-20 07:15:38 UTC | buscando alterações desde 2026-12-20T05:15:38Z
[04:01:17]   Progresso: 100/1051 obras verificadas
[04:01:45]   429 (limite de requisições), tentativa 1/5. Aguardando 15s...
   ...
[04:10:20]   Progresso: 1000/1051 obras verificadas
[04:10:33]   Obra 1027/1051 (OBRA_X): 1 forms
[04:10:34]     Gravado: {'forms_removidos': 1, 'forms_inseridos': 1, 'cv_removidos': 14, 'cv_inseridos': 14}
[04:10:44] Extração concluída: {'obras_com_forms': 1, 'forms': 1, 'custom_values': 14, 'sem_acesso': 639} | 0 obras com erro.
[04:10:44] Execução registrada: 2026-12-21T07:00:25Z
```

**Reconciliação semanal:** recarregou as 30 obras com diferença, cerca de **105 mil formulários e 1,09 milhão de valores de campos**, em cerca de 1h30, renovando o token automaticamente no meio da execução.

```
[05:37:00] Renovando token (tempo)...
[05:47:24] Extração concluída: {'obras_com_forms': 30, 'forms': 105425, 'custom_values': 1090512, 'sem_acesso': 0} | 0 obras com erro.
```

---

## Stack

Python (requests, pyodbc, pandas, argparse) · API REST com OAuth 2.0 (2-legged e 3-legged) · SQL Server (T-SQL, staging, índices, `sp_getapplock`) · Git · Azure DevOps (Repos, Pull Requests, Pipelines) · Qlik Sense

---

## Aprendizados

- **Carga incremental não é só um filtro de data:** a marca d'água só pode avançar depois de uma gravação bem-sucedida, senão o dado se perde em silêncio.
- **Incremental precisa de reconciliação:** APIs nem sempre marcam toda alteração. Uma conferência periódica de contagens pega o que escapou.
- **Falha parcial é melhor que falha total:** isolar a gravação por obra transformou "nada carregado" em "uma obra para tentar de novo".
- **Migrar em paralelo:** criar as tabelas novas ao lado das antigas permitiu validar em produção sem risco para quem consome os dados.

---

**Thiago Reis**: [GitHub](https://github.com/thiagosreis13)
