# -*- coding: utf-8 -*-
"""
Import behavior of the top-level package, checked in fresh interpreters.

pydeequ.v2 must import without SPARK_VERSION, and the 1.x names on `pydeequ`
must behave as they did when the package imported them eagerly.
"""

import os
import subprocess
import sys
import textwrap


def run_python(code: str, **env_overrides) -> subprocess.CompletedProcess:
    env = {k: v for k, v in os.environ.items() if k != "SPARK_VERSION"}
    env.update(env_overrides)
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_v2_imports_without_spark_version():
    result = run_python(
        """
        import pydeequ.v2
        from pydeequ.v2 import Check, CheckLevel, VerificationSuite
        """
    )
    assert result.returncode == 0, result.stderr


def test_1x_names_on_the_package():
    result = run_python(
        """
        import pydeequ

        # Submodules are reachable as attributes before anything imports them.
        assert pydeequ.checks.Check is pydeequ.Check
        assert pydeequ.PyDeequSession is pydeequ.PyDeequSession
        for name in ("Check", "CheckLevel", "AnalysisRunner", "ColumnProfilerRunner",
                     "PyDeequSession", "deequ_maven_coord", "f2j_maven_coord", "checks"):
            assert name in dir(pydeequ), name

        namespace = {}
        exec("from pydeequ import *", namespace)
        for name in ("Check", "CheckLevel", "AnalysisRunner", "ColumnProfilerRunner",
                     "PyDeequSession", "DEEQU_MAVEN_COORD", "deequ_maven_coord",
                     "f2j_maven_coord", "SparkSession"):
            assert name in namespace, name
        assert namespace["deequ_maven_coord"] == namespace["DEEQU_MAVEN_COORD"]
        """,
        SPARK_VERSION="3.5",
    )
    assert result.returncode == 0, result.stderr
