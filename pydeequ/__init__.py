# -*- coding: utf-8 -*-
# Copyright 2020 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
#     http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
# ANY KIND, either express or implied. See the License for the specific
# language governing permissions and limitations under the License.
"""
PyDeequ - Python API for Deequ data quality library.

For PyDeequ 2.0 (Spark Connect), use:
    from pydeequ.v2 import VerificationSuite, Check, CheckLevel
    from pydeequ.v2.predicates import eq, gte

For PyDeequ 1.x (Legacy Py4J), set SPARK_VERSION env var and use:
    from pydeequ import deequ_maven_coord
    from pydeequ.checks import Check, CheckLevel
"""
import importlib
from typing import TYPE_CHECKING

__version__ = "1.7.0"

f2j_maven_coord = "net.sourceforge.f2j:arpack_combined_all"

# The 1.x API's top-level names. They load on first use, because the 1.x modules
# need SPARK_VERSION at import time and pydeequ.v2 users don't set it.
_LAZY_NAMES = {
    "AnalysisRunner": ("pydeequ.analyzers", "AnalysisRunner"),
    "Check": ("pydeequ.checks", "Check"),
    "CheckLevel": ("pydeequ.checks", "CheckLevel"),
    "ColumnProfilerRunner": ("pydeequ.profiles", "ColumnProfilerRunner"),
    "DEEQU_MAVEN_COORD": ("pydeequ.configs", "DEEQU_MAVEN_COORD"),
    "deequ_maven_coord": ("pydeequ.configs", "DEEQU_MAVEN_COORD"),
    # 1.x imported SparkSession here, so `from pydeequ import *` provided it.
    "SparkSession": ("pyspark.sql", "SparkSession"),
}

# Submodules that 1.x imported eagerly, so `import pydeequ; pydeequ.checks` worked.
_LAZY_SUBMODULES = (
    "analyzers",
    "check_functions",
    "checks",
    "configs",
    "metrics",
    "pandas_utils",
    "profiles",
    "repository",
    "scala_utils",
)

__all__ = sorted([*_LAZY_NAMES, *_LAZY_SUBMODULES, "PyDeequSession", "f2j_maven_coord"])

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from pydeequ.checks import CheckLevel


def __getattr__(name):
    if name in _LAZY_NAMES:
        module_name, attr = _LAZY_NAMES[name]
        value = getattr(importlib.import_module(module_name), attr)
    elif name in _LAZY_SUBMODULES:
        value = importlib.import_module(f"{__name__}.{name}")
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))


class PyDeequSession:
    """
    For interacting with PyDeequ Modules at the "Runner" Level
    """

    def __init__(self, spark_session: "SparkSession"):
        self._spark_session = spark_session
        self._sc = spark_session.sparkContext
        self._jvm = spark_session._jvm

    def createColumnProfileRunner(self):
        from pydeequ.profiles import ColumnProfilerRunner

        return ColumnProfilerRunner(self._spark_session)

    def createAnalysisRunner(self):
        from pydeequ.analyzers import AnalysisRunner

        return AnalysisRunner(self._spark_session)

    def createCheck(self, level: "CheckLevel", description: str, constraints=None):
        from pydeequ.checks import Check

        return Check(self._spark_session, level, description, constraints)
