# Câncer de mama: porte dos estudos e evolução dos inícios informados

**Wellington Freitas · MVP de Análise de Dados e Boas Práticas · v2.0**

[Notebook executado](MVP_Cancer_Mama_v2.ipynb) · [Relatório para leitura offline](Relatorio_MVP.html)

Este projeto usa o [ClinicalTrials.gov](https://clinicaltrials.gov/) para descrever o número de inscritos por fase clínica e comparar inícios informados com inícios efetivos. A unidade de análise é um estudo identificado pelo código NCT. Não há modelagem preditiva.

## Resultados da edição analisada

| Pergunta | Recorte e evidência | Cuidado |
|---|---|---|
| H1 — Como varia o porte por fase? | 5.052 intervencionais com fase aplicável e inscrições efetivas. Medianas de 26 na fase 1 e 380,5 na fase 3. | As fases têm composições distintas. |
| H2 — Como evoluíram os inícios? | 11.294 registros de 2010 a 2024. O máximo informado é 1.057 em 2024; o máximo efetivo é 898 em 2023. | Faltava o tipo de início em 73,3% dos registros de 2010. |

A análise preserva zeros e extremos. Remover os 51 estudos acima do P99 de H1 diminuiria a mediana da fase 3 para 336, embora a mediana geral permanecesse em 48.

## Reproduzir

1. Abra o [Google Colab](https://colab.research.google.com/) e importe o notebook pela aba de upload ou via GitHub, usando a URL do arquivo público.
2. Inicie uma sessão Python 3 com CPU e execute todas as células na ordem. Não são necessários credenciais para a fonte, dados locais, montagem do Drive ou GPU.
3. Confira na seção 3.2 os 17.105 registros e o SHA-256. A seção 5.5 valida os identificadores e as visões finais: 17.105 × 9 na base preparada, 5.052 × 9 em H1 e 11.294 × 9 em H2.
4. A última tabela localiza os critérios de avaliação. A seção 6 registra as referências e a assistência de IA.

**Ambiente da execução local:** Python 3.12.16, pandas 2.2.3, NumPy 2.3.5, Matplotlib 3.10.8, Requests 2.34.2, urllib3 2.8.0 e IPython 9.19.1. As versões instaladas são impressas na seção 3. Não há operações aleatórias. Os resultados salvos foram produzidos localmente em uma sessão limpa de IPython. A validação no Colab e o compartilhamento dos links são etapas da publicação pelo autor.

## Dados e atualização

[API v2](https://clinicaltrials.gov/data-api/api) · [Termos de uso](https://clinicaltrials.gov/terms-conditions) · [Template da disciplina](https://colab.research.google.com/drive/183mCH-PPPs8MLtcgq2Z1CeHzEJNyMXgJ)

Busca por condição `breast cancer`, 18 páginas, oito campos. API 2.0.5, edição processada em 11/12/2026 às 10:00:07 segundo a fonte. Extração em 12/12/2026 às 14:25:14 UTC. A versão histórica em JSON comprimido acompanha o notebook. O hash dos bytes descomprimidos é `a746c8e9c4ec64713056d9dc28594ae787cb26442951b43649a9b20921fb8e05`.

O registro recebe atualizações. Para uma coleta independente, execute `atual = coletar()` depois da seção 3.1. A nova consulta requer internet e não altera os resultados históricos. Uma nova edição exige reprocessar as tabelas e revisar as interpretações. A projeção, a junção das fases, as conversões de tipo, a derivação do ano e os recortes estão documentados no notebook. Não há dados individuais de pacientes.

## Conteúdo

- `MVP_Cancer_Mama_v2.ipynb` — relatório principal, dados, código e saídas.
- `Relatorio_MVP.html` — leitura com figuras e tabelas; baixe e abra no navegador. O código pode ser expandido. O bloco de dados compactados fica apenas no notebook.
- `README.md` — escopo, reprodução e resultados.

