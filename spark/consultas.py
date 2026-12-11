import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)


def main():

    parser = argparse.ArgumentParser(
        description="Analise distribuida de logs com Spark"
    )

    parser.add_argument(
        "consulta",
        choices=["q1", "q2", "q3", "q4", "q5"],
        help="Consulta que sera executada"
    )

    parser.add_argument(
        "entrada",
        help="Caminho do CSV no HDFS"
    )

    parser.add_argument(
        "saida",
        help="Diretorio de saida no HDFS"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("AnaliseLogs-" + args.consulta.upper())
        .getOrCreate()
    )

    # Define explicitamente os tipos das colunas
    esquema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("ip", StringType(), True),
        StructField("recurso", StringType(), True),
        StructField("status", IntegerType(), True),
        StructField("bytes", LongType(), True)
    ])

    try:

        # Le os dados diretamente do HDFS
        logs = (
            spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .schema(esquema)
            .csv(args.entrada)
        )

        # Q1 - Quantidade total de acessos
        if args.consulta == "q1":

            resultado = logs.agg(
                F.count("*").alias("total")
            )

        # Q2 - Quantidade de acessos por IP
        elif args.consulta == "q2":

            resultado = (
                logs.groupBy("ip")
                .agg(
                    F.count("*").alias("quantidade")
                )
                .orderBy("ip")
            )

        # Q3 - Quantidade de acessos por status HTTP
        elif args.consulta == "q3":

            resultado = (
                logs.groupBy("status")
                .agg(
                    F.count("*").alias("quantidade")
                )
                .orderBy("status")
            )

        # Q4 - Soma dos bytes por recurso
        elif args.consulta == "q4":

            resultado = (
                logs.groupBy("recurso")
                .agg(
                    F.sum("bytes").alias("total_bytes")
                )
                .orderBy("recurso")
            )

        # Q5 - Dez recursos mais acessados
        elif args.consulta == "q5":

            resultado = (
                logs.groupBy("recurso")
                .agg(
                    F.count("*").alias("quantidade")
                )
                .orderBy(
                    F.desc("quantidade"),
                    F.asc("recurso")
                )
                .limit(10)
            )

        # Grava o resultado no HDFS
        (
            resultado.write
            .mode("errorifexists")
            .option("header", "true")
            .csv(args.saida)
        )

        print(
            f"Consulta {args.consulta.upper()} "
            f"concluida com sucesso!"
        )

        print(f"Resultado gravado em: {args.saida}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
