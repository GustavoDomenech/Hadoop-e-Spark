import csv
import io
import os
import shlex
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)

ENTRADA = "hdfs:///dados/logs/logs_10m.csv"

SPLITS_HADOOP = {
    1: 536870912,
    2: 268435456,
    4: 134217728,
}

PARTICOES_SPARK = {
    1: 536870912,
    2: 268435456,
    4: 134217728,
}

REPETICOES = 3
VOLUMES = (1, 2, 4)
FRAMEWORKS = ("hadoop", "spark")

RESULTADOS = ROOT / "resultados"
LOGS = RESULTADOS / "logs"

LOTE = "paralelismo_" + datetime.now().strftime("%Y%m%d_%H%M%S")
ARQUIVO_TEMPOS = RESULTADOS / f"tempos_{LOTE}.csv"
ARQUIVO_MEDIANAS = RESULTADOS / f"medianas_{LOTE}.csv"

ENV = os.environ.copy()
ENV.setdefault("SPARK_HOME", "/opt/spark")

# Prepara o ambiente Python do Spark.
spark_home = Path(ENV["SPARK_HOME"])
py4j = list((spark_home / "python" / "lib").glob("py4j-*.zip"))

python_paths = [str(spark_home / "python")]
python_paths.extend(str(p) for p in py4j)

if ENV.get("PYTHONPATH"):
    python_paths.append(ENV["PYTHONPATH"])

ENV["PYTHONPATH"] = os.pathsep.join(python_paths)


def verificar_ambiente():
    for programa in ("hadoop", "spark-submit", "hdfs"):
        if shutil.which(programa) is None:
            raise RuntimeError(f"Comando não encontrado: {programa}")

    arquivos = (
        ROOT / "hadoop" / "logs-mapreduce.jar",
        ROOT / "spark" / "consultas.py",
    )

    for arquivo in arquivos:
        if not arquivo.is_file():
            raise RuntimeError(f"Arquivo não encontrado: {arquivo}")

    teste = subprocess.run(
        ["hdfs", "dfs", "-test", "-e", ENTRADA],
        env=ENV,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    if teste.returncode != 0:
        raise RuntimeError(f"Entrada não encontrada no HDFS: {ENTRADA}")


def criar_comando(framework, p, repeticao, saida):
    if framework == "hadoop":
        return [
            "hadoop", "jar",
            "hadoop/logs-mapreduce.jar",
            "LogDriver", "q2",
            ENTRADA,
            saida,
            str(SPLITS_HADOOP[p]),
        ]

    tamanho = PARTICOES_SPARK[p]

    return [
        "spark-submit",
        "--master", "yarn",
        "--deploy-mode", "client",
        "--name", f"Paralelismo-Oficial-Q2-P{p}-R{repeticao}",
        "--conf", f"spark.executor.instances={p}",
        "--conf", "spark.executor.cores=1",
        "--conf", f"spark.sql.files.maxPartitionBytes={tamanho}",
        "--conf", f"spark.sql.files.minPartitionNum={p}",
        "--conf", f"spark.sql.files.maxPartitionNum={p}",
        "--conf", "spark.sql.shuffle.partitions=1",
        "--conf", "spark.sql.adaptive.enabled=false",
        "--conf", "spark.speculation=false",
        "spark/consultas.py",
        "q2",
        ENTRADA,
        saida,
    ]


def validar_saida(framework, saida):
    comando = ["hdfs", "dfs", "-cat", f"{saida}/part-*"]

    resultado = subprocess.run(
        comando,
        env=ENV,
        capture_output=True,
        text=True,
    )

    if resultado.returncode != 0:
        raise RuntimeError(resultado.stderr.strip())

    quantidade_ips = 0
    total_acessos = 0

    if framework == "spark":
        leitor = csv.reader(io.StringIO(resultado.stdout))
        next(leitor, None)  # Ignora o cabeçalho.

        for linha in leitor:
            if len(linha) >= 2:
                quantidade_ips += 1
                total_acessos += int(linha[1])

    else:
        for linha in resultado.stdout.splitlines():
            campos = linha.split("\t")

            if len(campos) == 2:
                quantidade_ips += 1
                total_acessos += int(campos[1])

    return quantidade_ips, total_acessos


def executar():
    LOGS.mkdir(parents=True, exist_ok=True)
    RESULTADOS.mkdir(parents=True, exist_ok=True)

    verificar_ambiente()

    colunas = [
        "lote",
        "framework",
        "consulta",
        "paralelismo",
        "unidade",
        "execucao",
        "tempo_s",
        "codigo_saida",
        "validacao",
        "ips",
        "acessos",
        "saida_hdfs",
        "log",
        "detalhe_erro",
    ]

    tempos = {}

    print(f"\nLote: {LOTE}")
    print("Iniciando 18 execuções oficiais de Q2...\n")

    with open(ARQUIVO_TEMPOS, "w", newline="", encoding="utf-8") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=colunas)
        escritor.writeheader()

        for repeticao in range(1, REPETICOES + 1):
            print(f"\n========== RODADA {repeticao}/{REPETICOES} ==========")

            for p in VOLUMES:
                for framework in FRAMEWORKS:

                    unidade = "mappers" if framework == "hadoop" else "executores"

                    saida = (
                        f"/dados/benchmark/{LOTE}/{framework}/"
                        f"q2_p{p}_run{repeticao}"
                    )

                    nome_log = (
                        f"{LOTE}_{framework}_q2_p{p}_run{repeticao}.log"
                    )

                    caminho_log = LOGS / nome_log

                    comando = criar_comando(
                        framework, p, repeticao, saida
                    )

                    print(
                        f"\n[{framework.upper()}] "
                        f"P{p} | Execução {repeticao}/{REPETICOES}"
                    )
                    print(f"Log: {caminho_log}")

                    with open(caminho_log, "w", encoding="utf-8") as log:
                        log.write("$ " + shlex.join(comando) + "\n\n")
                        log.flush()

                        inicio = time.perf_counter()

                        processo = subprocess.run(
                            comando,
                            stdout=log,
                            stderr=subprocess.STDOUT,
                            env=ENV,
                            text=True,
                        )

                        duracao = time.perf_counter() - inicio

                    ips = ""
                    acessos = ""
                    detalhe = ""

                    if processo.returncode == 0:
                        try:
                            ips, acessos = validar_saida(framework, saida)

                            validacao = (
                                "OK"
                                if ips == 500 and acessos == 10000000
                                else "FALHOU"
                            )

                        except Exception as erro:
                            validacao = "FALHOU"
                            detalhe = str(erro)
                    else:
                        validacao = "FALHOU"
                        detalhe = f"Código de saída: {processo.returncode}"

                    linha = {
                        "lote": LOTE,
                        "framework": framework,
                        "consulta": "Q2",
                        "paralelismo": p,
                        "unidade": unidade,
                        "execucao": repeticao,
                        "tempo_s": f"{duracao:.3f}",
                        "codigo_saida": processo.returncode,
                        "validacao": validacao,
                        "ips": ips,
                        "acessos": acessos,
                        "saida_hdfs": saida,
                        "log": str(caminho_log.relative_to(ROOT)),
                        "detalhe_erro": detalhe,
                    }

                    escritor.writerow(linha)
                    arquivo.flush()

                    print(f"Tempo: {duracao:.3f} segundos")
                    print(f"Validação: {validacao}")

                    if validacao != "OK":
                        print("ERRO: confira o log da execução.")
                        print(f"Tempos parciais salvos em: {ARQUIVO_TEMPOS}")
                        sys.exit(1)

                    tempos.setdefault((framework, p), []).append(duracao)

    # Calcula as medianas depois das 18 execuções.
    colunas_mediana = [
        "lote",
        "framework",
        "paralelismo",
        "unidade",
        "execucoes",
        "mediana_s",
        "media_s",
        "minimo_s",
        "maximo_s",
    ]

    with open(
        ARQUIVO_MEDIANAS, "w", newline="", encoding="utf-8"
    ) as arquivo:
        escritor = csv.DictWriter(
            arquivo, fieldnames=colunas_mediana
        )
        escritor.writeheader()

        for framework in FRAMEWORKS:
            for p in VOLUMES:
                valores = tempos[(framework, p)]

                unidade = "mappers" if framework == "hadoop" else "executores"

                escritor.writerow({
                    "lote": LOTE,
                    "framework": framework,
                    "paralelismo": p,
                    "unidade": unidade,
                    "execucoes": len(valores),
                    "mediana_s": f"{statistics.median(valores):.3f}",
                    "media_s": f"{statistics.mean(valores):.3f}",
                    "minimo_s": f"{min(valores):.3f}",
                    "maximo_s": f"{max(valores):.3f}",
                })

    print("\n========== RESULTADO FINAL ==========")
    print(f"Tempos brutos: {ARQUIVO_TEMPOS}")
    print(f"Medianas:      {ARQUIVO_MEDIANAS}")

    print("\nMedianas:")
    for framework in FRAMEWORKS:
        for p in VOLUMES:
            mediana = statistics.median(tempos[(framework, p)])
            print(f"{framework.upper():7} P{p}: {mediana:.3f} s")


if __name__ == "__main__":
    try:
        executar()
    except Exception as erro:
        print(f"\nERRO: {erro}")
        sys.exit(1)
