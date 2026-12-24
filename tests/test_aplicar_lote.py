"""Testes do lote de CDC com Spark e Delta de verdade.

Sem pyspark instalado, este arquivo é ignorado. Para rodar:
    pip install -r requirements-dev.txt   (exige Java 17)
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark"))

import job  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    construtor = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    sessao = delta.configure_spark_with_delta_pip(construtor).getOrCreate()
    yield sessao
    sessao.stop()


def pedido(pedido_id, status, **extras):
    return {"pedido_id": pedido_id, "status": status, "valor": 10.5, **extras}


def evento(op, linha, lsn):
    """Envelope do Debezium: delete traz só `before`; insert e snapshot, só `after`."""
    return json.dumps(
        {
            "op": op,
            "before": linha if op in "ud" else None,
            "after": None if op == "d" else linha,
            "source": {"lsn": lsn, "ts_ms": 1_700_000_000_000 + lsn},
        }
    )


@pytest.fixture
def aplicar(spark, tmp_path, monkeypatch):
    """Aplica os lotes em ordem e devolve {pedido_id: status} do Delta."""
    monkeypatch.setattr(job, "DELTA_PATH", (tmp_path / "pedidos").as_posix())

    def executar(*lotes):
        for numero, eventos in enumerate(lotes):
            job.aplicar_lote(spark.createDataFrame([(e,) for e in eventos], "raw string"), numero)
        linhas = spark.read.format("delta").load(job.DELTA_PATH).collect()
        assert len({r.pedido_id for r in linhas}) == len(linhas), "pedido duplicado"
        return {r.pedido_id: r.status for r in linhas}

    return executar


CARGA = [
    evento("c", pedido(1, "novo"), 10),
    evento("c", pedido(2, "novo"), 11),
    evento("u", pedido(2, "pago"), 12),
]


def test_lote_so_com_criacoes(aplicar):
    assert aplicar(CARGA[:2]) == {1: "novo", 2: "novo"}


def test_lote_so_com_deletes(aplicar):
    assert aplicar(CARGA, [evento("d", pedido(1, "novo"), 20)]) == {2: "pago"}


def test_pedido_alterado_e_apagado_no_mesmo_lote(aplicar):
    lote = [evento("u", pedido(1, "pago"), 20), evento("d", pedido(1, "pago"), 21)]
    assert aplicar(CARGA, lote) == {2: "pago"}


def test_pedido_criado_e_apagado_no_mesmo_lote(aplicar):
    lote = [evento("c", pedido(3, "novo"), 20), evento("d", pedido(3, "novo"), 21)]
    assert aplicar(CARGA, lote) == {1: "novo", 2: "pago"}


def test_delete_na_primeira_carga(aplicar):
    assert aplicar([*CARGA, evento("d", pedido(1, "novo"), 13)]) == {2: "pago"}


def test_pedido_apagado_e_recriado_no_mesmo_lote(aplicar):
    lote = [evento("d", pedido(1, "novo"), 20), evento("c", pedido(1, "pago"), 21)]
    assert aplicar(CARGA, lote) == {1: "pago", 2: "pago"}


def test_lsn_e_comparado_como_numero(aplicar):
    lote = [evento("u", pedido(1, "enviado"), 100), evento("u", pedido(1, "pago"), 99)]
    assert aplicar(CARGA, lote) == {1: "enviado", 2: "pago"}


def test_reprocessar_nao_muda_o_resultado(aplicar):
    lote = [evento("u", pedido(1, "pago"), 20), evento("d", pedido(2, "pago"), 21)]
    assert aplicar(CARGA, lote) == aplicar(CARGA, lote, CARGA, lote) == {1: "pago"}


def test_coluna_nova_chega_ao_delta(spark, aplicar):
    aplicar(CARGA, [evento("u", pedido(1, "pago", cupom="BLACK50"), 20)])
    linhas = spark.read.format("delta").load(job.DELTA_PATH).collect()
    assert {r.pedido_id: r.cupom for r in linhas} == {1: "BLACK50", 2: None}
