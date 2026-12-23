# -*- coding: utf-8 -*-
# pylint: disable=redefined-outer-name
import logging


# @pytest.yield_fixture(autouse=True)
def setup_pyspark():
    # Imported here so that collecting tests/v2 doesn't need SPARK_VERSION.
    from pyspark.sql import SparkSession

    from pydeequ import deequ_maven_coord, f2j_maven_coord

    return (
        SparkSession.builder.master("local[*]")
        .config("spark.executor.memory", "2g")
        .config("spark.jars.packages", deequ_maven_coord)
        .config("spark.pyspark.python", "/usr/bin/python3")
        .config("spark.pyspark.driver.python", "/usr/bin/python3")
        .config("spark.jars.excludes", f2j_maven_coord)
        .config("spark.driver.extraJavaOptions", "-XX:+UseG1GC")
        .config("spark.executor.extraJavaOptions", "-XX:+UseG1GC")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    )
