# End-to-End Data Pipeline

Pipeline demonstrativo de arquitetura Medallion, integrando cinco projetos independentes por commits fixados em `dependencies.json`. Dados exclusivamente fictícios.

## Arquitetura

```mermaid
flowchart LR
 A[Gerador sintético: dimensão cliente] --> B[Origem de eventos SQLite]
 B --> C[Bronze: log e checkpoint]
 C --> D[Silver: último estado e qualidade]
 D --> E[Quarentena Parquet]
 D --> F[Gold: indicadores por status]
 F --> G[Ponteiro de snapshot]
 C --> H[Auditoria]
 D --> H
 F --> H
```

O gerador original fornece a dimensão de clientes; um adaptador cria eventos financeiros fictícios versionados. Bronze mantém o log imutável em SQLite com watermark composto e exporta JSONL em fluxo. Silver usa deduplicação determinística, validação referencial e regras de qualidade. Gold agrega valores em centavos e quantidade por status. O monitor registra etapas e falhas.

A publicação local usa snapshots independentes e substituição atômica do ponteiro CURRENT após escrita de Silver e Gold. Uma falha de qualidade preserva o snapshot publicado, mas o log Bronze e checkpoint já confirmados permanecem disponíveis para reconstrução. A camada Silver é reconstruída a partir de todo o Bronze em cada execução; não representa merge incremental em lakehouse. O exemplo pressupõe um escritor por diretório, sem garantia de atomicidade distribuída entre auditoria e publicação. Snapshots anteriores e incompletos permanecem para inspeção e requerem política de retenção do consumidor.

## Execução

Python 3.11, Java 17 e Git.

```bash
python -m pip install -r requirements.txt
python bootstrap.py
python pipeline.py --entities 10000 --version 1
python pipeline.py --entities 10000 --version 2
python -m unittest discover -s tests -v
python benchmark.py
```

Os cinco componentes são obtidos diretamente dos próprios repositórios em revisões imutáveis; a integração não replica manualmente as implementações. O teste integrado verifica carga inicial, atualização, bloqueio de qualidade, preservação do snapshot, replay, idempotência, checkpoint, auditoria e agregações Gold.

O benchmark mede geração de dados, ingestão, exportação, transformações, qualidade, escrita Parquet e auditoria em ambiente local, com aquecimento e três repetições por cenário. A consulta de verificação Gold fica fora da medição. Volumes iniciais de 10 mil e 100 mil entidades foram escolhidos para validar o fluxo completo, não para extrapolar desempenho em cluster.

## Resultados da validação

O [GitHub Actions](https://github.com/KetlenGeo/end-to-end-data-pipeline/actions/runs/46544321973) confirmou o teste integrado e 12 medições no commit `cbfb8dbb0e189444bd6e01f7ffff90a00b51c9b2`. Spark 4.0.1, Python 3.11.18, local[2].

| Entidades | Carga inicial (s) | Carga incremental (s) |
| ---: | ---: | ---: |
| 10000 | 1.643 | 1.304 |
| 100000 | 2.980 | 2.429 |

As cargas incrementais recebem metade do volume inicial, mas reconstroem a Silver integralmente. As medianas incluem geração, processamento e persistência local; a verificação Gold é externa ao cronômetro. Não são comparações entre estratégias equivalentes nem evidência de escalabilidade em cluster.

[Medições originais](benchmarks/resultados.jsonl).

## Revisão de qualidade de código

A revisão funcional com Ruff e cobertura de testes foi concluída no [GitHub Actions](https://github.com/KetlenGeo/end-to-end-data-pipeline/actions/runs/46547244620). Cobertura de linhas observada na revisão: 87%. A cobertura não comprova ausência de defeitos. A validação automática executa testes e análise estática em alterações de código; verificações de segurança e benchmarks podem ser acionadas manualmente em Actions. Os resultados históricos permanecem associados aos commits e ambientes originais.
