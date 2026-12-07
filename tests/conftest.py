import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


def _sessao():
    s = (SparkSession.builder.master("local[2]")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "America/Sao_Paulo")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


@pytest.fixture()
def spark():
    # Testes de transformação não precisam de Iceberg: rodam rápido, sem baixar jars.
    # getOrCreate por teste: os testes de integração encerram a sessão, e os seguintes recriam.
    return _sessao()
