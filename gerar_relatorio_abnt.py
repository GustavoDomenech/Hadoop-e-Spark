#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Gera um PDF com capa institucional e quatro páginas de conteúdo.

Uso na raiz de analise-logs:
    py -m pip install reportlab
    py gerar_relatorio_abnt.py

Mantenha o logotipo em assets/logo_ufpel.png. A capa não recebe numeração;
a primeira página textual é numerada como 1. Somente os gráficos são coloridos.
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path
from typing import Dict, List

try:
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_RIGHT, TA_LEFT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.units import cm
    from reportlab.platypus import (
        SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image,
        PageBreak,
    )
except ImportError:
    print("Dependencia ausente. Instale com: py -m pip install reportlab")
    sys.exit(1)

INSTITUICAO = "UNIVERSIDADE FEDERAL DE PELOTAS"
CENTRO = "Centro de Desenvolvimento Tecnológico"
CURSO = "Curso de Ciência da Computação"
AUTORES = [
    "Gustavo Domenech de Souza - 23103144",
    "Lorenzo Baldissera Saldanha - 23101361",
]
CIDADE_ANO = "Pelotas, 2026"
TITULO = "Implementação e comparação entre Hadoop MapReduce e Apache Spark"
SUBTITULO = "Implementação e comparação entre Hadoop MapReduce e Apache Spark"

BASE = Path(__file__).resolve().parent
RESULTADOS = BASE / "resultados"
GRAFICOS = RESULTADOS / "graficos"
ARQ_MEDIANAS_PRINCIPAL = RESULTADOS / "medianas_principal.csv"
ARQ_ESTATISTICAS_PARALELISMO = RESULTADOS / "estatisticas_paralelismo.csv"
ARQ_GRAFICO_PRINCIPAL = GRAFICOS / "benchmark_principal_q2.png"
ARQ_GRAFICO_PARALELISMO = GRAFICOS / "paralelismo_q2_medianas.png"
ARQ_GRAFICO_VARIABILIDADE = GRAFICOS / "paralelismo_q2_variabilidade.png"
LOGO_UFPEL = BASE / "assets" / "logo_ufpel.png"

PRETO = colors.black
BRANCO = colors.white


def ler_csv(caminho: Path) -> List[dict]:
    if not caminho.is_file():
        raise FileNotFoundError(f"Arquivo não encontrado: {caminho}")
    with caminho.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def obter_dados():
    principal = ler_csv(ARQ_MEDIANAS_PRINCIPAL)
    paralelismo = ler_csv(ARQ_ESTATISTICAS_PARALELISMO)
    mp = {(r["framework"].lower(), r["volume"].lower()): r for r in principal}
    ml = {(r["framework"].lower(), int(r["paralelismo"])): r for r in paralelismo}

    esperado_principal = {(f, v) for f in ("hadoop", "spark") for v in ("10k", "1m", "10m")}
    esperado_paralelismo = {(f, p) for f in ("hadoop", "spark") for p in (1, 2, 4)}
    if esperado_principal - set(mp):
        raise ValueError(f"Resultados principais ausentes: {sorted(esperado_principal - set(mp))}")
    if esperado_paralelismo - set(ml):
        raise ValueError(f"Resultados de paralelismo ausentes: {sorted(esperado_paralelismo - set(ml))}")
    return mp, ml


def num(v, casas=3):
    return f"{float(v):.{casas}f}".replace(".", ",")


def percentual(v):
    return f"{float(v):.2f}%".replace(".", ",")


def variacao(base, comparado):
    return (comparado / base - 1) * 100


def estilos():
    s = getSampleStyleSheet()
    # Texto corrido: fonte serifada 12, alinhamento justificado, 1,5 entrelinhas
    # e recuo de primeira linha de 1,25 cm.
    s.add(ParagraphStyle(
        name="CorpoABNT", parent=s["BodyText"], fontName="Times-Roman",
        fontSize=12, leading=18, textColor=PRETO, alignment=TA_JUSTIFY,
        firstLineIndent=1.25 * cm, spaceBefore=0, spaceAfter=0,
        allowWidows=0, allowOrphans=0,
    ))
    s.add(ParagraphStyle(
        name="TituloABNT", parent=s["Title"], fontName="Times-Bold",
        fontSize=14, leading=17, textColor=PRETO, alignment=TA_CENTER,
        spaceBefore=0, spaceAfter=5,
    ))
    s.add(ParagraphStyle(
        name="SubtituloABNT", parent=s["Normal"], fontName="Times-Roman",
        fontSize=12, leading=15, textColor=PRETO, alignment=TA_CENTER,
        spaceAfter=8,
    ))
    s.add(ParagraphStyle(
        name="AutorABNT", parent=s["Normal"], fontName="Times-Roman",
        fontSize=10, leading=12, textColor=PRETO, alignment=TA_RIGHT,
        spaceAfter=4,
    ))
    s.add(ParagraphStyle(
        name="SecaoABNT", parent=s["Heading2"], fontName="Times-Bold",
        fontSize=12, leading=15, textColor=PRETO, alignment=TA_LEFT,
        spaceBefore=8, spaceAfter=4, keepWithNext=True,
    ))
    s.add(ParagraphStyle(
        name="LegendaABNT", parent=s["Normal"], fontName="Times-Roman",
        fontSize=10, leading=12, textColor=PRETO, alignment=TA_LEFT,
        spaceBefore=2, spaceAfter=1,
    ))
    s.add(ParagraphStyle(
        name="FonteABNT", parent=s["Normal"], fontName="Times-Roman",
        fontSize=10, leading=12, textColor=PRETO, alignment=TA_LEFT,
        spaceBefore=1, spaceAfter=4,
    ))
    s.add(ParagraphStyle(
        name="CelulaABNT", parent=s["Normal"], fontName="Times-Roman",
        fontSize=8.5, leading=10, textColor=PRETO, alignment=TA_LEFT,
    ))
    s.add(ParagraphStyle(
        name="CelulaCabABNT", parent=s["Normal"], fontName="Times-Bold",
        fontSize=8.5, leading=10, textColor=PRETO, alignment=TA_LEFT,
    ))
    return s


def par(text, style):
    return Paragraph(text, style)


def tabela(dados, larguras, s, padding=2.5):
    linhas = []
    for i, linha in enumerate(dados):
        estilo = s["CelulaCabABNT"] if i == 0 else s["CelulaABNT"]
        linhas.append([item if isinstance(item, Paragraph) else Paragraph(str(item), estilo) for item in linha])
    tab = Table(linhas, colWidths=larguras, repeatRows=1, hAlign="LEFT")
    tab.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), BRANCO),
        ("TEXTCOLOR", (0, 0), (-1, -1), PRETO),
        ("GRID", (0, 0), (-1, -1), 0.45, PRETO),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), padding),
        ("BOTTOMPADDING", (0, 0), (-1, -1), padding),
    ]))
    return tab


def rotulo_tabela(n, titulo, s):
    return par(f"Tabela {n} - {titulo}", s["LegendaABNT"])


def fonte_tabela(s):
    return par("Fonte: elaboração própria (2026).", s["FonteABNT"])


def figura(n, titulo, caminho, fonte, largura, altura_max, s):
    if not caminho.is_file():
        raise FileNotFoundError(f"Imagem não encontrada: {caminho}")
    img = Image(str(caminho))
    proporcao = img.imageHeight / img.imageWidth
    img.drawWidth = largura
    img.drawHeight = largura * proporcao
    if img.drawHeight > altura_max:
        fator = altura_max / img.drawHeight
        img.drawWidth *= fator
        img.drawHeight *= fator
    img.hAlign = "CENTER"
    return [
        par(f"Figura {n} - {titulo}", s["LegendaABNT"]),
        img,
        par(f"Fonte: {fonte}.", s["FonteABNT"]),
    ]


def pagina_capa_e_numeracao(canvas, doc):
    """Desenha a capa institucional na primeira página e pagina o texto a partir de 1."""
    canvas.saveState()
    largura, altura = A4

    if doc.page == 1:
        # Cabeçalho institucional no mesmo estilo da capa de referência enviada.
        canvas.setFillColor(PRETO)
        canvas.setFont("Times-Bold", 12)
        canvas.drawCentredString(largura / 2, altura - 42, INSTITUICAO)

        canvas.setFont("Times-Bold", 11)
        canvas.drawCentredString(largura / 2, altura - 72, CENTRO)
        canvas.drawCentredString(largura / 2, altura - 100, CURSO)

        # Logotipo oficial extraído do documento de referência do usuário.
        if not LOGO_UFPEL.is_file():
            raise FileNotFoundError(
                f"Logotipo não encontrado: {LOGO_UFPEL}. "
                "Mantenha assets/logo_ufpel.png junto ao script."
            )
        tamanho_logo = 116
        canvas.drawImage(
            str(LOGO_UFPEL),
            (largura - tamanho_logo) / 2,
            520,
            width=tamanho_logo,
            height=tamanho_logo,
            preserveAspectRatio=True,
            mask="auto",
        )

        canvas.setFont("Times-Bold", 14)
        canvas.drawCentredString(largura / 2, 330, TITULO)

        canvas.setFont("Times-Bold", 11)
        canvas.drawCentredString(largura / 2, 164, AUTORES[0])
        canvas.drawCentredString(largura / 2, 143, AUTORES[1])

        canvas.setFont("Times-Bold", 11)
        canvas.drawCentredString(largura / 2, 42, CIDADE_ANO)
    else:
        # A capa não recebe número. A primeira página textual aparece como página 1.
        canvas.setFillColor(PRETO)
        canvas.setFont("Times-Roman", 10)
        canvas.drawRightString(
            largura - 2 * cm, altura - 1.5 * cm, str(doc.page - 1)
        )

    canvas.restoreState()


def construir(saida: Path, principal: Dict[tuple, dict], paralelo: Dict[tuple, dict]):
    s = estilos()
    doc = SimpleDocTemplate(
        str(saida), pagesize=A4,
        leftMargin=3 * cm, rightMargin=2 * cm,
        topMargin=3 * cm, bottomMargin=2 * cm,
        title="Análise distribuída de logs HTTP",
        author="; ".join(AUTORES),
        subject="Comparação entre Hadoop MapReduce e Apache Spark",
    )
    corpo = s["CorpoABNT"]
    sec = s["SecaoABNT"]
    # A primeira página é a capa institucional, desenhada no callback do canvas.
    # O PageBreak inicia o conteúdo na página seguinte, cuja numeração será 1.
    story = [PageBreak()]

    # PÁGINA 1 DO TEXTO
    story += [
        par("1 INTRODUÇÃO", sec),
        par(
            "Este trabalho apresenta a implementação de consultas sobre logs de acesso HTTP em arquivos CSV, usando Hadoop MapReduce e Apache Spark. O objetivo foi executar operações de contagem e agregação de forma distribuída e comparar o tempo de processamento dos frameworks em diferentes volumes de dados. Também foi avaliado o efeito de alterar o paralelismo na consulta de acessos por endereço IP.", corpo
        ),
        par("2 DADOS E CONSULTAS", sec),
        par(
            "Os registros possuem as colunas <b>timestamp</b>, <b>ip</b>, <b>recurso</b>, <b>status</b> e <b>bytes</b>. Os arquivos maiores foram gerados por um script próprio, com semente 42 e até 500 endereços IP distintos. O benchmark principal utilizou 10 mil, 1 milhão e 10 milhões de registros. Um arquivo de 100 registros foi usado na validação inicial.", corpo
        ),
        rotulo_tabela(1, "Consultas implementadas em cada framework", s),
    ]
    consultas = [
        ["Consulta", "Operação", "Hadoop", "Spark"],
        ["Q1", "Quantidade total de acessos", "Sim", "Sim"],
        ["Q2", "Acessos por endereço IP", "Sim", "Sim"],
        ["Q3", "Quantidade por status HTTP", "Sim", "Sim"],
        ["Q4", "Soma de bytes por recurso", "-", "Sim"],
        ["Q5", "Dez recursos mais acessados, com desempate pelo nome", "-", "Sim"],
    ]
    story += [tabela(consultas, [1.5*cm, 9.3*cm, 2.0*cm, 2.0*cm], s), fonte_tabela(s)]
    story += [
        par("3 IMPLEMENTAÇÃO E VALIDAÇÃO", sec),
        par(
            "No Hadoop, Q1, Q2 e Q3 usam Mappers específicos para gerar os pares intermediários e um Reducer compartilhado para somar os valores. No Spark, Q1 a Q5 foram implementadas com DataFrames, esquema explícito e operações de agrupamento, agregação e ordenação. A Q5 ordena pela contagem em ordem decrescente e pelo recurso em ordem crescente nos empates.", corpo
        ),
        par(
            "A validação foi feita com o arquivo de exemplo e os resultados esperados. Q1, Q2 e Q3 foram conferidas nos dois frameworks; Q4 e Q5, no Spark. No exemplo, Q1 totalizou 100 acessos. Q3 apresentou 74 respostas 200, 7 respostas 301, 5 respostas 403, 10 respostas 404 e 4 respostas 500. As saídas foram preservadas na pasta de validação.", corpo
        ),
        PageBreak(),
    ]

    # PÁGINA 2
    story += [
        par("4 AMBIENTE E METODOLOGIA", sec),
        rotulo_tabela(2, "Configuração do ambiente de execução", s),
    ]
    ambiente = [
        ["Item", "Configuração observada"],
        ["Cluster", "Xivoco: um master e três workers"],
        ["Versões", "Hadoop 3.5.0; Spark 3.5.6; Java 17.0.20.1; Python 3.10.12"],
        ["Armazenamento", "HDFS com blocos de 128 MiB"],
        ["YARN", "8 GiB e 8 vCores anunciados por NodeManager"],
        ["CPU", "No cgroup v2 consultado em cada worker, cpu.max = 100000 100000 (cota de 1 CPU equivalente)."],
    ]
    story += [tabela(ambiente, [3.0*cm, 11.8*cm], s), fonte_tabela(s)]
    story += [
        par(
            "No benchmark principal, a consulta Q2 foi executada nos três volumes, com três repetições por framework e volume. O tempo medido incluiu inicialização e submissão do processo, leitura do HDFS, processamento e gravação da saída no HDFS. A geração e o envio dos arquivos ficaram fora da medição. Para comparar os cenários, foi utilizada a mediana.", corpo
        ),
        par("5 EXPERIMENTO PRINCIPAL: VOLUME DE DADOS", sec),
        rotulo_tabela(3, "Mediana do tempo da consulta Q2", s),
    ]
    dados_principal = [["Registros", "Hadoop (s)", "Spark (s)", "Menor tempo"]]
    for vol, nome in (("10k", "10 mil"), ("1m", "1 milhão"), ("10m", "10 milhões")):
        h = float(principal[("hadoop", vol)]["mediana_s"])
        sp = float(principal[("spark", vol)]["mediana_s"])
        dados_principal.append([nome, num(h), num(sp), "Hadoop" if h < sp else "Spark"])
    story += [tabela(dados_principal, [3.2*cm, 3.0*cm, 3.0*cm, 3.3*cm], s), fonte_tabela(s)]
    story += figura(1, "Mediana do tempo da Q2 nos três volumes", ARQ_GRAFICO_PRINCIPAL,
                    "resultados das execuções do projeto", 12.8*cm, 7.0*cm, s)

    h10k, sp10k = (float(principal[(f, "10k")]["mediana_s"]) for f in ("hadoop", "spark"))
    h1m, sp1m = (float(principal[(f, "1m")]["mediana_s"]) for f in ("hadoop", "spark"))
    h10m, sp10m = (float(principal[(f, "10m")]["mediana_s"]) for f in ("hadoop", "spark"))
    story.append(par(
        f"Nos volumes de 10 mil e 1 milhão, o Hadoop foi mais rápido: o Spark levou {num(variacao(h10k, sp10k), 2)}% e {num(variacao(h1m, sp1m), 2)}% a mais, respectivamente. Com 10 milhões, o Spark foi {num((h10m-sp10m)/h10m*100, 2)}% mais rápido. Assim, o resultado variou conforme o volume processado.", corpo
    ))
    story.append(PageBreak())

    # PÁGINA 3
    story += [
        par("6 EXPERIMENTO DE PARALELISMO", sec),
        par(
            "O segundo experimento manteve Q2 e o volume de 10 milhões de registros, variando o paralelismo entre P1, P2 e P4. No Hadoop, foram usados 1, 2 e 4 splits/Mappers. No Spark, foram configurados 1, 2 e 4 executores, com um core por executor e o mesmo número de partições de leitura. Foi mantido um Reducer no Hadoop e uma partição de shuffle no Spark. A execução especulativa foi desabilitada nos dois frameworks.", corpo
        ),
        rotulo_tabela(4, "Configuração de paralelismo", s),
    ]
    conf = [
        ["Configuração", "Hadoop", "Spark"],
        ["P1", "1 split / Mapper", "1 executor / 1 partição"],
        ["P2", "2 splits / Mappers", "2 executores / 2 partições"],
        ["P4", "4 splits / Mappers", "4 executores / 4 partições"],
    ]
    story += [tabela(conf, [3.0*cm, 5.8*cm, 5.8*cm], s), fonte_tabela(s)]
    story += [rotulo_tabela(5, "Medianas do tempo da consulta Q2", s)]
    med = [["Configuração", "Hadoop (s)", "Spark (s)"]]
    for p in (1, 2, 4):
        med.append([f"P{p}", num(paralelo[("hadoop", p)]["mediana_s"]), num(paralelo[("spark", p)]["mediana_s"])])
    story += [tabela(med, [4.0*cm, 5.3*cm, 5.3*cm], s), fonte_tabela(s)]
    story += figura(2, "Medianas do experimento de paralelismo", ARQ_GRAFICO_PARALELISMO,
                    "resultados das execuções do projeto", 12.4*cm, 6.3*cm, s)

    hp1, hp2, hp4 = (float(paralelo[("hadoop", p)]["mediana_s"]) for p in (1, 2, 4))
    sp1, sp2, sp4 = (float(paralelo[("spark", p)]["mediana_s"]) for p in (1, 2, 4))
    story.append(par(
        f"P2 apresentou a menor mediana nos dois frameworks. Em relação a P1, reduziu o tempo em {num((hp1-hp2)/hp1*100, 2)}% no Hadoop e {num((sp1-sp2)/sp1*100, 2)}% no Spark. De P2 para P4, o tempo aumentou {num((hp4-hp2)/hp2*100, 2)}% no Hadoop e {num((sp4-sp2)/sp2*100, 2)}% no Spark. Portanto, aumentar o paralelismo não garantiu uma execução mais rápida.", corpo
    ))
    story.append(PageBreak())

    # PÁGINA 4
    story += [
        par("7 VARIAÇÃO ENTRE AS EXECUÇÕES", sec),
        par(
            "Além da mediana, foram calculados média, desvio-padrão amostral, amplitude e coeficiente de variação (CV) das três repetições. Como houve apenas três execuções por cenário, as estatísticas são interpretadas de forma descritiva.", corpo
        ),
        rotulo_tabela(6, "Estatísticas do experimento de paralelismo", s),
    ]
    var = [["Framework", "Config.", "Mediana (s)", "Média (s)", "Desvio (s)", "CV"]]
    for f, nome in (("hadoop", "Hadoop"), ("spark", "Spark")):
        for p in (1, 2, 4):
            r = paralelo[(f, p)]
            var.append([nome, f"P{p}", num(r["mediana_s"]), num(r["media_s"]), num(r["desvio_padrao_s"]), percentual(r["cv_percentual"])])
    story += [tabela(var, [2.25*cm, 1.7*cm, 2.7*cm, 2.4*cm, 2.4*cm, 1.5*cm], s), fonte_tabela(s)]
    story += figura(3, "Coeficiente de variação dos tempos no experimento de paralelismo", ARQ_GRAFICO_VARIABILIDADE,
                    "resultados das execuções do projeto", 10.2*cm, 4.4*cm, s)
    story += [
        par("8 DISCUSSÃO E LIMITAÇÕES", sec),
        par(
            "Todos os CVs ficaram abaixo de 5%. O menor foi do Hadoop P1 (0,73%), seguido do Spark P2 (0,79%). Embora o YARN anunciasse 8 vCores por worker, o cgroup consultado indicou cota de cerca de 1 CPU por worker. Isso pode ter contribuído para o resultado de P4, mas não permite atribuir a piora apenas à CPU, pois a coordenação e a carga compartilhada também interferem.", corpo
        ),
        par("9 CONCLUSÃO", sec),
        par(
            "As consultas foram implementadas e validadas. No benchmark principal, o Hadoop foi mais rápido nos volumes menores e o Spark no volume de 10 milhões. No teste de paralelismo, P2 foi a melhor configuração nos dois frameworks, enquanto P4 não trouxe ganho. Assim, a configuração adequada depende do volume de dados e dos recursos disponíveis no ambiente avaliado.", corpo
        ),
    ]

    doc.build(
        story,
        onFirstPage=pagina_capa_e_numeracao,
        onLaterPages=pagina_capa_e_numeracao,
    )


def main():
    parser = argparse.ArgumentParser(description="Gera o relatório em PDF com apresentação ABNT.")
    parser.add_argument("--saida", default="relatorio_analise_logs_abnt.pdf", help="Caminho do PDF de saída.")
    args = parser.parse_args()
    try:
        principal, paralelo = obter_dados()
        saida = Path(args.saida)
        if not saida.is_absolute():
            saida = BASE / saida
        saida.parent.mkdir(parents=True, exist_ok=True)
        construir(saida, principal, paralelo)
        print(f"Relatório gerado: {saida}")
        print(f"Tamanho: {saida.stat().st_size / 1024:.1f} KB")
    except (FileNotFoundError, ValueError, KeyError) as e:
        print(f"Não foi possível gerar o relatório: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
