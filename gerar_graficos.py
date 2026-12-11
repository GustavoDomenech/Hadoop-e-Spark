#!/usr/bin/env python3
"""Gera gráficos e estatísticas dos experimentos a partir dos CSVs registrados."""
import csv
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent
RESULTADOS = ROOT / "resultados"
GRAFICOS = RESULTADOS / "graficos"
GRAFICOS.mkdir(parents=True, exist_ok=True)


def carregar_csv(caminho):
    with caminho.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def gravar_csv(caminho, campos, linhas):
    with caminho.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=campos)
        writer.writeheader()
        writer.writerows(linhas)


def principal():
    dados = carregar_csv(RESULTADOS / "tempos_brutos.csv")
    grupos = defaultdict(list)
    for linha in dados:
        if linha.get("codigo_saida", "0") != "0":
            continue
        grupos[(linha["framework"].lower(), linha["volume"])].append(float(linha["tempo_s"]))

    ordem_volumes = ["10k", "1m", "10m"]
    linhas = []
    medianas = {}
    for fw in ("hadoop", "spark"):
        for volume in ordem_volumes:
            valores = grupos[(fw, volume)]
            if not valores:
                raise ValueError(f"Sem execuções para {fw}/{volume} em tempos_brutos.csv")
            mediana = statistics.median(valores)
            media = statistics.mean(valores)
            desvio = statistics.stdev(valores) if len(valores) > 1 else 0.0
            cv = (desvio / media * 100) if media else 0.0
            medianas[(fw, volume)] = mediana
            linhas.append({
                "framework": fw,
                "volume": volume,
                "execucoes": len(valores),
                "mediana_s": f"{mediana:.3f}",
                "media_s": f"{media:.3f}",
                "desvio_padrao_s": f"{desvio:.3f}",
                "cv_percentual": f"{cv:.2f}",
                "minimo_s": f"{min(valores):.3f}",
                "maximo_s": f"{max(valores):.3f}",
            })

    gravar_csv(
        RESULTADOS / "medianas_principal.csv",
        ["framework", "volume", "execucoes", "mediana_s", "media_s", "desvio_padrao_s", "cv_percentual", "minimo_s", "maximo_s"],
        linhas,
    )

    fig, ax = plt.subplots(figsize=(8.4, 5.0))
    x = range(len(ordem_volumes))
    for fw, nome in (("hadoop", "Hadoop MapReduce"), ("spark", "Apache Spark")):
        y = [medianas[(fw, v)] for v in ordem_volumes]
        ax.plot(x, y, marker="o", linewidth=2.2, markersize=7, label=nome)
        for xi, yi in zip(x, y):
            deslocamento = -13 if fw == "hadoop" else 9
            ax.annotate(
                f"{yi:.2f}", (xi, yi), textcoords="offset points",
                xytext=(0, deslocamento), ha="center", fontsize=8
            )
    ax.set_xticks(list(x), ["10 mil", "1 milhão", "10 milhões"])
    ax.set_xlabel("Quantidade de registros")
    ax.set_ylabel("Tempo mediano (segundos)")
    ax.set_title("Experimento principal — consulta Q2")
    ax.grid(axis="y", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(GRAFICOS / "benchmark_principal_q2.png", dpi=220, bbox_inches="tight")
    plt.close(fig)


def paralelismo():
    dados = carregar_csv(RESULTADOS / "tempos_paralelismo_20261210_214615.csv")
    grupos = defaultdict(list)
    for linha in dados:
        if linha.get("validacao") != "OK" or linha.get("codigo_saida") != "0":
            continue
        grupos[(linha["framework"].lower(), int(linha["paralelismo"]))].append(float(linha["tempo_s"]))

    ps = [1, 2, 4]
    medianas = {}
    estatisticas = []
    for fw in ("hadoop", "spark"):
        for p in ps:
            valores = grupos[(fw, p)]
            if len(valores) != 3:
                raise ValueError(f"Esperadas 3 execuções para {fw} P{p}; encontradas {len(valores)}")
            media = statistics.mean(valores)
            mediana = statistics.median(valores)
            desvio = statistics.stdev(valores)
            cv = desvio / media * 100 if media else 0.0
            medianas[(fw, p)] = mediana
            estatisticas.append({
                "framework": fw,
                "paralelismo": p,
                "unidade": "mappers" if fw == "hadoop" else "executores",
                "execucoes": len(valores),
                "mediana_s": f"{mediana:.3f}",
                "media_s": f"{media:.3f}",
                "desvio_padrao_s": f"{desvio:.3f}",
                "cv_percentual": f"{cv:.2f}",
                "amplitude_s": f"{max(valores)-min(valores):.3f}",
                "minimo_s": f"{min(valores):.3f}",
                "maximo_s": f"{max(valores):.3f}",
            })

    gravar_csv(
        RESULTADOS / "estatisticas_paralelismo.csv",
        ["framework", "paralelismo", "unidade", "execucoes", "mediana_s", "media_s", "desvio_padrao_s", "cv_percentual", "amplitude_s", "minimo_s", "maximo_s"],
        estatisticas,
    )

    # Gráfico de medianas: barras agrupadas por framework.
    fig, ax = plt.subplots(figsize=(8.4, 5.0))
    posicoes = list(range(len(ps)))
    largura = 0.34
    hadoop = [medianas[("hadoop", p)] for p in ps]
    spark = [medianas[("spark", p)] for p in ps]
    barras_h = ax.bar([p - largura/2 for p in posicoes], hadoop, largura, label="Hadoop MapReduce")
    barras_s = ax.bar([p + largura/2 for p in posicoes], spark, largura, label="Apache Spark")
    ax.bar_label(barras_h, fmt="%.2f", padding=3, fontsize=8)
    ax.bar_label(barras_s, fmt="%.2f", padding=3, fontsize=8)
    ax.set_xticks(posicoes, ["P1", "P2", "P4"])
    ax.set_xlabel("Configuração de paralelismo")
    ax.set_ylabel("Tempo mediano (segundos)")
    ax.set_title("Experimento de paralelismo — consulta Q2")
    ax.grid(axis="y", alpha=0.3)
    ax.legend()
    ax.set_ylim(0, max(max(hadoop), max(spark)) * 1.18)
    fig.tight_layout()
    fig.savefig(GRAFICOS / "paralelismo_q2_medianas.png", dpi=220, bbox_inches="tight")
    plt.close(fig)

    # Gráfico do coeficiente de variação.
    fig, ax = plt.subplots(figsize=(8.4, 5.0))
    cv_h = [float(next(r["cv_percentual"] for r in estatisticas if r["framework"] == "hadoop" and r["paralelismo"] == p)) for p in ps]
    cv_s = [float(next(r["cv_percentual"] for r in estatisticas if r["framework"] == "spark" and r["paralelismo"] == p)) for p in ps]
    barras_h = ax.bar([p - largura/2 for p in posicoes], cv_h, largura, label="Hadoop MapReduce")
    barras_s = ax.bar([p + largura/2 for p in posicoes], cv_s, largura, label="Apache Spark")
    ax.bar_label(barras_h, fmt="%.2f%%", padding=3, fontsize=8)
    ax.bar_label(barras_s, fmt="%.2f%%", padding=3, fontsize=8)
    ax.set_xticks(posicoes, ["P1", "P2", "P4"])
    ax.set_xlabel("Configuração de paralelismo")
    ax.set_ylabel("Coeficiente de variação (%)")
    ax.set_title("Variabilidade dos tempos — três repetições")
    ax.grid(axis="y", alpha=0.3)
    ax.legend()
    ax.set_ylim(0, max(max(cv_h), max(cv_s)) * 1.25)
    fig.tight_layout()
    fig.savefig(GRAFICOS / "paralelismo_q2_variabilidade.png", dpi=220, bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    principal()
    paralelismo()
    print("Gráficos e estatísticas gerados em resultados/.")
