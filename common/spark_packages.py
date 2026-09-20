"""
EDB022 - Atividade 8 - resolucao das dependencias Maven do Spark.

O conector Kafka do Spark e publicado por versao de Spark E por versao de
Scala (`spark-sql-kafka-0-10_<scala>:<spark>`). Passar um jar compilado para
Scala 2.12 a uma distribuicao PySpark compilada com Scala 2.13 (ou vice-versa)
falha em tempo de execucao com:

    java.lang.NoSuchMethodError:
    'scala.collection.mutable.WrappedArray scala.Predef$.wrapRefArray(...)'

porque `Predef.wrapRefArray` passou a devolver `ArraySeq` no Scala 2.13.

Este modulo descobre as duas versoes a partir da propria instalacao do
PySpark, evitando coordenadas fixas no README ou na linha de comando.
"""
import glob
import os
import re

import pyspark

POSTGRES_JDBC_VERSION = os.environ.get("POSTGRES_JDBC_VERSION", "42.7.3")


def spark_version() -> str:
    """Versao do Spark correspondente ao PySpark instalado (ex.: "4.2.0")."""
    return pyspark.__version__


def scala_binary_version(default: str = "2.13") -> str:
    """Versao binaria do Scala usada pela distribuicao PySpark instalada.

    Lida do jar `scala-library-<x.y>.<patch>.jar` que acompanha o PySpark.
    PySpark 3.x costuma trazer Scala 2.12; PySpark 4.x, Scala 2.13.
    """
    jars_dir = os.path.join(os.path.dirname(pyspark.__file__), "jars")
    for jar in glob.glob(os.path.join(jars_dir, "scala-library-*.jar")):
        match = re.search(r"scala-library-(\d+\.\d+)\.", os.path.basename(jar))
        if match:
            return match.group(1)
    return default


def maven_packages() -> str:
    """String pronta para `--packages` / `spark.jars.packages`."""
    return ",".join(
        [
            f"org.apache.spark:spark-sql-kafka-0-10_{scala_binary_version()}:{spark_version()}",
            f"org.postgresql:postgresql:{POSTGRES_JDBC_VERSION}",
        ]
    )


if __name__ == "__main__":
    print(maven_packages())
