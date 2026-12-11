# Análise Distribuída de Logs com Hadoop MapReduce e Apache Spark

Projeto acadêmico de análise de logs HTTP em CSV, utilizando Hadoop MapReduce (Java) e Apache Spark (PySpark) em um cluster disponibilizado pelo ambiente Xivoco.

## 1. Objetivo

Implementar consultas distribuídas sobre registros de acesso a um servidor web e comparar o desempenho de Hadoop MapReduce e Spark. O trabalho também avalia o efeito de diferentes níveis de paralelismo na consulta de acessos por endereço IP.

## 2. Consultas implementadas

| Consulta | Descrição | Hadoop | Spark |
|---|---|:---:|:---:|
| Q1 | Quantidade total de acessos | Sim | Sim |
| Q2 | Quantidade de acessos por endereço IP | Sim | Sim |
| Q3 | Quantidade de acessos por status HTTP | Sim | Sim |
| Q4 | Soma de bytes transferidos por recurso | — | Sim |
| Q5 | Dez recursos mais acessados, em ordem decrescente de quantidade e com desempate pelo nome do recurso em ordem crescente | — | Sim |

Q4 e Q5 foram implementadas somente em Spark. No Hadoop, foram implementadas Q1, Q2 e Q3.

## 3. Estrutura do projeto

```text
Hadoop-e-Spark/
├── dados/
│   ├── logs_exemplo.csv
│   └── resultados_esperados.txt
├── hadoop/
│   ├── logs-mapreduce.jar
│   └── src/
│       ├── LogDriver.java
│       ├── LogMapper.java
│       ├── LogMapperQ1.java
│       ├── LogMapperQ3.java
│       └── LogReducer.java
├── spark/
│   └── consultas.py
├── resultados/
│   ├── benchmark_principal/
│   ├── benchmark_paralelismo/
│   ├── validacao/
│   ├── graficos/
│   ├── logs/
│   │   └── diagnostico/
│   ├── tempos_brutos.csv
│   ├── medianas_principal.csv
│   ├── tempos_paralelismo_20261210_214615.csv
│   ├── medianas_paralelismo_20261210_214615.csv
│   └── estatisticas_paralelismo.csv
├── gerar_logs.py
├── benchmark.py
├── benchmark_paralelismo.py
├── gerar_graficos.py
└── README.md
```

Os arquivos de entrada dos experimentos maiores não são armazenados no repositório, pois podem ser regenerados pelo script `gerar_logs.py`. As saídas processadas, os CSVs de medição e os logs das execuções foram preservados em `resultados/`.

## 4. Formato e geração dos dados

O CSV utiliza o cabeçalho e as colunas:

```text
timestamp,ip,recurso,status,bytes
```

O gerador cria registros sintéticos e reproduzíveis. Por padrão, utiliza semente aleatória `42`, até 500 endereços IP distintos e data inicial `2026-10-01T00:00:00`. Os parâmetros podem ser alterados pela linha de comando.

Para gerar os três volumes utilizados no benchmark principal:

```bash
python3 gerar_logs.py --registros 10000 --saida dados/logs_10k.csv
python3 gerar_logs.py --registros 1000000 --saida dados/logs_1m.csv
python3 gerar_logs.py --registros 10000000 --saida dados/logs_10m.csv
```

A quantidade indicada corresponde aos registros de dados; o gerador também escreve uma linha de cabeçalho. O arquivo `dados/logs_exemplo.csv` contém o conjunto pequeno utilizado na validação inicial.

## 5. Ambiente de execução

Os experimentos foram executados no cluster Xivoco, com um nó master e três workers. As versões observadas durante as execuções foram:

- Hadoop 3.5.0;
- Apache Spark 3.5.6;
- Java 17.0.20.1;
- Python 3.10.12.

O HDFS utilizou blocos de 128 MiB. O YARN anunciava 8 GiB e 8 vCores por NodeManager. Entretanto, a inspeção do cgroup v2 dos workers mostrou `cpu.max = 100000 100000`, equivalente a uma cota de aproximadamente um CPU-equivalente por worker. Portanto, os vCores anunciados pelo YARN não devem ser interpretados como a quantidade efetiva de CPU disponível aos processos no ambiente.

Essas características são importantes para interpretar os resultados, principalmente no experimento com quatro tarefas ou executores.

## 6. Preparação do ambiente Xivoco

Esta seção descreve o procedimento para iniciar um novo ambiente Xivoco e preparar o projeto. O script `iniciar-cluster.sh` é fornecido pelo ambiente Xivoco no diretório do usuário; ele não faz parte deste repositório.

### 6.1 Abrir o ambiente e iniciar o cluster

1. Entre na plataforma Xivoco e inicie/abra uma sessão de laboratório com o cluster Hadoop/Spark.
2. Abra o terminal do nó **master**.
3. No terminal do master, execute:

```bash
cd /home/aluno
./iniciar-cluster.sh
```

O script inicia os serviços e os nós disponibilizados para a sessão. Aguarde a inicialização terminar antes de executar os trabalhos.

### 6.2 Verificar HDFS e YARN

Confira se os DataNodes do HDFS estão ativos:

```bash
hdfs dfsadmin -report
```

Confira se os NodeManagers dos workers foram registrados no YARN:

```bash
yarn node -list
```

No ambiente utilizado neste trabalho, esperávamos encontrar três NodeManagers ativos, correspondentes aos três workers. Se algum nó não aparecer, não inicie os benchmarks: verifique a inicialização do cluster primeiro.

Também é possível conferir as versões instaladas:

```bash
hadoop version
spark-submit --version
java -version
python3 --version
```

### 6.3 Baixar o projeto no master

Se o repositório ainda não estiver no ambiente, clone-o no master:

```bash
cd /home/aluno
git clone https://github.com/GustavoDomenech/Hadoop-e-Spark.git
cd Hadoop-e-Spark
```

Se já existir uma cópia do projeto, entre nela e atualize:

```bash
cd /home/aluno/Hadoop-e-Spark
git pull
```

Os comandos seguintes devem ser executados a partir da raiz do repositório, onde estão as pastas `hadoop/`, `spark/`, `dados/` e `resultados/`.

### 6.4 Configurar o ambiente Python do Spark

Na sessão do terminal em que os comandos Spark serão executados, configure:

```bash
export SPARK_HOME=/opt/spark
export PYTHONPATH="$SPARK_HOME/python:$(find "$SPARK_HOME/python/lib" -name 'py4j-*.zip' | head -n 1):$PYTHONPATH"
```

- `SPARK_HOME` informa onde o Spark está instalado.
- `PYTHONPATH` inclui os módulos Python do Spark e a biblioteca Py4J, utilizada na comunicação entre Python e a JVM.
- Se abrir outro terminal, pode ser necessário repetir esses comandos.

### 6.5 Compilar o Hadoop

A compilação do código Java e a criação do JAR são feitas com:

```bash
mkdir -p hadoop/build

javac -encoding UTF-8 \
  -classpath "$(hadoop classpath)" \
  -d hadoop/build hadoop/src/*.java

jar -cvf hadoop/logs-mapreduce.jar -C hadoop/build .
```

O `LogDriver` aceita `q1`, `q2` ou `q3`, o caminho de entrada, o caminho de saída e, opcionalmente, um tamanho de split em bytes. A execução especulativa de Maps e Reduces foi desabilitada no código utilizado no experimento de paralelismo.

## 7. Gerar e enviar os dados ao HDFS

Para uma demonstração rápida, envie primeiro o conjunto pequeno que já está no repositório:

```bash
hdfs dfs -mkdir -p /dados/logs
hdfs dfs -put -f dados/logs_exemplo.csv /dados/logs/
hdfs dfs -ls /dados/logs
```

Para reproduzir os benchmarks, gere os três volumes maiores:

```bash
python3 gerar_logs.py --registros 10000 --saida dados/logs_10k.csv
python3 gerar_logs.py --registros 1000000 --saida dados/logs_1m.csv
python3 gerar_logs.py --registros 10000000 --saida dados/logs_10m.csv
```

Envie os arquivos gerados ao HDFS:

```bash
hdfs dfs -put -f dados/logs_10k.csv /dados/logs/
hdfs dfs -put -f dados/logs_1m.csv /dados/logs/
hdfs dfs -put -f dados/logs_10m.csv /dados/logs/
hdfs dfs -ls /dados/logs
```

O parâmetro `-f` permite substituir um arquivo de mesmo nome no destino.

## 8. Executar as consultas

### 8.1 Hadoop MapReduce

Formato geral:

```bash
hadoop jar hadoop/logs-mapreduce.jar LogDriver <q1|q2|q3> <entrada-HDFS> <saida-HDFS>
```

Exemplo de Q2 com o conjunto pequeno:

```bash
hadoop jar hadoop/logs-mapreduce.jar LogDriver q2 \
  hdfs:///dados/logs/logs_exemplo.csv \
  hdfs:///dados/resultados/q2_hadoop_demo
```

### 8.2 Apache Spark

Formato geral:

```bash
spark-submit --master yarn --deploy-mode client \
  spark/consultas.py <q1|q2|q3|q4|q5> <entrada-HDFS> <saida-HDFS>
```

Exemplo de Q2 com o conjunto pequeno:

```bash
spark-submit --master yarn --deploy-mode client \
  spark/consultas.py q2 \
  hdfs:///dados/logs/logs_exemplo.csv \
  hdfs:///dados/resultados/q2_spark_demo
```

As consultas gravam os resultados em diretórios do HDFS. O modo de escrita `errorifexists` do Spark e o comportamento de saída do Hadoop não permitem reutilizar um diretório já existente; utilize um novo caminho a cada execução.

Para visualizar os resultados:

```bash
hdfs dfs -cat /dados/resultados/q2_hadoop_demo/part-*
hdfs dfs -cat /dados/resultados/q2_spark_demo/part-*
```

### 8.3 Diferenças de implementação

No Hadoop MapReduce, a lógica é dividida explicitamente em etapas. O Mapper lê cada registro e emite pares intermediários de chave e valor. Depois, o Reducer recebe os valores agrupados por chave e realiza a agregação. O Driver configura o trabalho, seleciona o Mapper, define os tipos e informa os caminhos de entrada e saída. Isso oferece maior controle sobre o fluxo de processamento, mas exige mais código e configuração.

No Spark, as consultas utilizam DataFrames e operações de alto nível, como `groupBy`, `agg`, `orderBy` e `limit`. O framework organiza o plano de execução e as etapas distribuídas. Isso torna a implementação mais curta e simples para consultas tabulares, embora parte do controle de baixo nível fique abstraída pelo framework.

Em resumo, Hadoop permite controlar explicitamente as etapas de MapReduce; Spark oferece uma API mais simples e expressiva para operações de dados.

## 9. Experimento principal de desempenho

A consulta Q2 foi executada nos volumes de 10 mil, 1 milhão e 10 milhões de registros, com três repetições para cada combinação de framework e volume.

Antes de executar, crie o diretório local utilizado para armazenar os logs:

```bash
mkdir -p resultados/logs
```

O script `benchmark.py` executa um framework e volume por chamada. Exemplo:

```bash
python3 benchmark.py --framework hadoop --volume 10k --repeticoes 3 --lote v2
python3 benchmark.py --framework hadoop --volume 1m  --repeticoes 3 --lote v2
python3 benchmark.py --framework hadoop --volume 10m --repeticoes 3 --lote v2

python3 benchmark.py --framework spark --volume 10k --repeticoes 3 --lote v2
python3 benchmark.py --framework spark --volume 1m  --repeticoes 3 --lote v2
python3 benchmark.py --framework spark --volume 10m --repeticoes 3 --lote v2
```

O parâmetro `--lote` identifica um conjunto de execuções. Ao repetir o experimento, utilize um novo nome de lote para não colidir com os diretórios de saída já existentes no HDFS. Os tempos são acrescentados a `resultados/tempos_brutos.csv`.

## 10. Experimento de paralelismo

O script `benchmark_paralelismo.py` executa automaticamente 18 trabalhos: Hadoop e Spark nas configurações P1, P2 e P4, com três repetições por configuração. Ele cria um identificador de lote com data e hora, diretórios de saída exclusivos no HDFS, logs e arquivos CSV com tempos e medianas.

As configurações utilizadas foram:

| Configuração | Hadoop | Spark |
|---|---|---|
| P1 | 1 split / Mapper | 1 executor e 1 partição de leitura |
| P2 | 2 splits / Mappers | 2 executores e 2 partições de leitura |
| P4 | 4 splits / Mappers | 4 executores e 4 partições de leitura |

O Hadoop utilizou tamanhos de split de 512, 256 e 128 MiB, respectivamente. No Spark, foram configurados os tamanhos máximos das partições de entrada e os limites mínimo e máximo de partições para 1, 2 e 4.

Para executar:

```bash
python3 benchmark_paralelismo.py
```

O script valida cada saída após a medição, verificando 500 IPs e 10 milhões de acessos. A validação não integra o tempo cronometrado.

As configurações não representam uma igualdade perfeita de recursos entre os frameworks: no Hadoop, os splits definem a divisão da leitura; no Spark, executores definem recursos de execução e partições definem a divisão do trabalho. No Spark, `spark.sql.shuffle.partitions=1` foi mantido fixo para não variar também o paralelismo das etapas de agregação. Assim, o experimento compara configurações de paralelismo de leitura, mantendo a etapa final de agregação mais controlada.

## 11. Critério de medição

Nos dois scripts de benchmark, o intervalo medido envolve a execução do processo externo do framework: inicialização e submissão, leitura do arquivo no HDFS, processamento e gravação do resultado no HDFS. A geração dos datasets e o envio ao HDFS são etapas anteriores e ficam fora do intervalo cronometrado.

Cada configuração foi executada três vezes. A mediana foi utilizada como medida principal de comparação. No experimento de paralelismo, também foram calculados média, desvio-padrão amostral, coeficiente de variação e amplitude dos tempos.

## 12. Resultados registrados

### 12.1 Experimento principal — mediana dos tempos

| Volume | Hadoop | Spark |
|---|---:|---:|
| 10 mil | 30,962 s | 36,961 s |
| 1 milhão | 36,908 s | 38,210 s |
| 10 milhões | 56,185 s | 43,679 s |

Nos volumes de 10 mil e 1 milhão, Hadoop apresentou menor tempo. Para 10 milhões de registros, Spark foi mais rápido. O resultado mostra que o desempenho observado depende do volume e dos custos de inicialização e execução de cada framework.

### 12.2 Experimento de paralelismo — mediana dos tempos

| Configuração | Hadoop | Spark |
|---|---:|---:|
| P1 | 65,687 s | 46,520 s |
| P2 | 55,889 s | 41,651 s |
| P4 | 57,257 s | 56,385 s |

P2 apresentou a menor mediana nos dois frameworks. O aumento para P4 não trouxe ganho adicional; no Spark, houve aumento expressivo do tempo mediano. Todas as 18 execuções do experimento de paralelismo foram concluídas com código de saída zero e validadas com 500 IPs e 10 milhões de acessos.

Os resultados são observações do ambiente utilizado e não devem ser generalizados para clusters com capacidade de hardware ou configuração diferentes.

## 13. Arquivos de resultados

- `resultados/tempos_brutos.csv`: tempos individuais do experimento principal.
- `resultados/medianas_principal.csv`: estatísticas agregadas do experimento principal.
- `resultados/tempos_paralelismo_20261210_214615.csv`: 18 tempos individuais do experimento de paralelismo.
- `resultados/medianas_paralelismo_20261210_214615.csv`: medianas calculadas pelo script de paralelismo.
- `resultados/estatisticas_paralelismo.csv`: média, mediana, desvio-padrão, coeficiente de variação e amplitude por configuração.
- `resultados/benchmark_principal/` e `resultados/benchmark_paralelismo/`: saídas dos trabalhos copiadas do HDFS.
- `resultados/validacao/`: saídas das consultas de validação com o conjunto de exemplo.
- `resultados/logs/`: logs das execuções; os testes preliminares estão em `resultados/logs/diagnostico/`.
- `resultados/graficos/`: figuras dos experimentos.

## 14. Preservar os resultados antes de encerrar o Xivoco

As saídas dos trabalhos ficam no HDFS, que utiliza os discos dos DataNodes. Em sessões nas quais os containers ou discos dos workers são recriados, não se deve considerar o HDFS como armazenamento permanente.

Copie as saídas importantes do HDFS para o diretório local do master antes de encerrar a sessão. Exemplo:

```bash
mkdir -p resultados/saidas_hdfs

hdfs dfs -get -f \
  /dados/resultados/q2_hadoop_demo \
  resultados/saidas_hdfs/
```

Para copiar uma pasta de benchmark, utilize o caminho do lote executado, por exemplo:

```bash
hdfs dfs -get -f \
  /dados/benchmark/v1 \
  resultados/benchmark_principal/
```

Depois, compacte ou transfira o diretório local para fora do ambiente. Os arquivos locais do master e os dados nos workers podem ter políticas de persistência diferentes; utilize também as opções de salvamento oferecidas pela plataforma Xivoco.

## 15. Geração dos gráficos

Com Python e Matplotlib instalados, os gráficos podem ser recriados a partir dos CSVs:

```bash
python3 -m pip install matplotlib
python3 gerar_graficos.py
```

As imagens são salvas em `resultados/graficos/`.
