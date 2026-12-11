import argparse
import csv
import subprocess
import time
import sys

from pathlib import Path


ENTRADAS = {
    "10k": "hdfs:///dados/logs/logs_10k.csv",
    "1m": "hdfs:///dados/logs/logs_1m.csv",
    "10m": "hdfs:///dados/logs/logs_10m.csv"
}


def executar_comando(comando, arquivo_log):
    inicio = time.perf_counter()

    with open(arquivo_log, "w") as log:
        processo = subprocess.run(
            comando,
            stdout=log,
            stderr=subprocess.STDOUT
        )

    fim = time.perf_counter()

    return round(fim - inicio, 3), processo.returncode


def registrar_resultado(dados):
    arquivo = Path("resultados/tempos_brutos.csv")

    novo = not arquivo.exists() or arquivo.stat().st_size == 0

    with arquivo.open("a", newline="") as csvfile:
        campos = [
            "lote",
            "framework",
            "consulta",
            "volume",
            "execucao",
            "tempo_s",
            "codigo_saida",
            "saida_hdfs",
            "log"
        ]

        escritor = csv.DictWriter(
            csvfile,
            fieldnames=campos
        )

        if novo:
            escritor.writeheader()

        escritor.writerow(dados)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--framework",
        choices=["hadoop", "spark"],
        required=True
    )

    parser.add_argument(
        "--volume",
        choices=["10k", "1m", "10m"],
        required=True
    )

    parser.add_argument(
        "--repeticoes",
        type=int,
        default=3
    )

    parser.add_argument(
        "--lote",
        default="v1"
    )

    args = parser.parse_args()

    if args.repeticoes < 1:
        parser.error("O numero de repeticoes deve ser positivo.")

    framework = args.framework
    volume = args.volume
    entrada = ENTRADAS[volume]

    diretorio_hdfs = (
        f"/dados/benchmark/{args.lote}/{framework}"
    )

    subprocess.run(
        ["hdfs", "dfs", "-mkdir", "-p", diretorio_hdfs],
        check=True
    )

    print(f"Framework: {framework}")
    print(f"Volume: {volume}")
    print(f"Repeticoes: {args.repeticoes}")

    for numero in range(1, args.repeticoes + 1):

        saida = (
            f"hdfs:///dados/benchmark/{args.lote}/"
            f"{framework}/q2_{volume}_run{numero}"
        )

        # Evita sobrescrever resultados anteriores
        verificacao = subprocess.run(
            ["hdfs", "dfs", "-test", "-e", saida],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )

        if verificacao.returncode == 0:
            print(f"ERRO: Saida ja existente: {saida}")
            print("Utilize outro valor para --lote.")
            sys.exit(1)

        nome_log = (
            f"resultados/logs/"
            f"{args.lote}_{framework}_{volume}_run{numero}.log"
        )

        if framework == "hadoop":
            comando = [
                "hadoop", "jar",
                "hadoop/logs-mapreduce.jar",
                "LogDriver",
                "q2",
                entrada,
                saida
            ]

        else:
            comando = [
                "spark-submit",
                "--master", "yarn",
                "--deploy-mode", "client",
                "--name", f"Benchmark-Q2-{volume}",
                "spark/consultas.py",
                "q2",
                entrada,
                saida
            ]

        print(f"\nIniciando execucao {numero}...")

        tempo, codigo = executar_comando(
            comando,
            nome_log
        )

        dados = {
            "lote": args.lote,
            "framework": framework,
            "consulta": "Q2",
            "volume": volume,
            "execucao": numero,
            "tempo_s": tempo,
            "codigo_saida": codigo,
            "saida_hdfs": saida,
            "log": nome_log
        }

        registrar_resultado(dados)

        if codigo != 0:
            print(f"ERRO na execucao {numero}.")
            print(f"Consulte o log: {nome_log}")
            sys.exit(1)

        print(f"Tempo: {tempo} segundos")
        print("Resultado registrado com sucesso.")

    print("\nExperimento finalizado!")


if __name__ == "__main__":
    main()
