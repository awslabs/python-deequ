# -*- coding: utf-8 -*-
"""
Golden wire-format tests shared with awslabs/deequ.

Each file in tests/v2/golden/ holds one request, base64-encoded, built here by
pydeequ's public builders: a verification request with every Constraint arm, both
check levels and every predicate operator; an analysis request with every Analyzer
arm; and profiler and suggestion requests with every option and every
ConstraintRuleSet value. Deequ's DeequRelationPluginGoldenTest decodes the same
files, checks every arm and value, and runs each request through the plugin. A
wire-format change on either side therefore fails a test in both repos.

If a change is intended, regenerate the files and copy them to Deequ's
src/test/resources/connect/golden/:

    python tests/v2/test_wire_golden.py --write
"""

import base64
import sys
from pathlib import Path

from pyspark.sql.connect.proto import relations_pb2

from pydeequ.analyzers import DataTypeInstances
from pydeequ.v2 import Check, CheckLevel
from pydeequ.v2.analyzers import (
    ApproxCountDistinct,
    ApproxQuantile,
    ApproxQuantiles,
    Completeness,
    Compliance,
    Correlation,
    CountDistinct,
    DataType,
    Distinctness,
    Entropy,
    Histogram,
    Maximum,
    MaxLength,
    Mean,
    Minimum,
    MinLength,
    MutualInformation,
    PatternMatch,
    Size,
    StandardDeviation,
    Sum,
    Uniqueness,
    UniqueValueRatio,
)
from pydeequ.v2.predicates import between, eq, gt, gte, lt, lte, neq
from pydeequ.v2.profiles import ColumnProfilerRunBuilder, KLLParameters
from pydeequ.v2.suggestions import ConstraintSuggestionRunBuilder, Rules
from pydeequ.v2.verification import AnalysisRunBuilder, VerificationRunBuilder

GOLDEN_DIR = Path(__file__).parent / "golden"

# Four rows with a column for every constraint and analyzer below. Deequ's test
# asserts the metric values this data gives.
INPUT_SQL = """SELECT * FROM VALUES
  (1, 1, 'alice', 'alice@example.com', 'https://example.com/a', '4111111111111111', '123-45-6789', 'active', 10.0, 12.0, 'x'),
  (2, 1, 'bob', 'bob@example.com', 'https://example.com/b', '5500000000000004', '234-56-7890', 'active', 20.0, 25.0, NULL),
  (3, 2, 'carol', 'carol@example.com', 'https://example.com/c', '340000000000009', '345-67-8901', 'pending', 30.0, 31.0, 'y'),
  (4, 1, 'dave', 'dave@example.com', 'https://example.com/d', '6011000000000004', '456-78-9012', 'inactive', 40.0, 44.0, 'z')
AS t(id, line_no, name, email, url, card, ssn, status, amount, total, note)"""


def input_relation() -> bytes:
    return relations_pb2.Relation(sql=relations_pb2.SQL(query=INPUT_SQL)).SerializeToString()


def build_verification_request() -> bytes:
    # One constraint per Constraint arm, in field-number order, each with an
    # assertion that only the intended metric satisfies on INPUT_SQL.
    error_check = (
        Check(CheckLevel.Error, "golden error check")
        .isComplete("id")
        .hasCompleteness("note", eq(0.75), hint="one null")
        .areComplete(["id", "name"])
        .haveCompleteness(["name", "note"], neq(1.0))
        .hasSize(eq(4))
        .isUnique("id")
        .hasUniqueness(["id", "line_no"], eq(1.0))
        .areUnique(["id", "name"])
        .isPrimaryKey("id", ["line_no"])
        .where("amount > 0")
        .hasDistinctness(["status"], eq(0.75))
        .hasUniqueValueRatio(["status"], between(0.66, 0.67))
        .hasMin("amount", eq(10.0))
        .hasMax("amount", eq(40.0))
        .hasMean("amount", eq(25.0))
        .hasSum("amount", eq(100.0))
        .hasStandardDeviation("amount", lt(11.2))
        .hasMinLength("name", eq(3.0))
        .hasMaxLength("name", eq(5.0))
        .hasApproxQuantile("amount", 0.5, lte(30.0))
        .hasEntropy("status", gt(1.0))
        .hasCorrelation("amount", "total", gt(0.9))
        .hasPattern("email", r"^[a-z]+@example\.com$")
        .containsCreditCardNumber("card")
        .containsEmail("email")
        .containsURL("url")
        .containsSocialSecurityNumber("ssn")
        .satisfies("amount < total", "amount below total", columns=["amount", "total"])
        .isContainedIn("status", ["active", "pending", "inactive"])
        .isNonNegative("amount")
        .isPositive("amount")
        .isLessThan("amount", "total")
        .isLessThanOrEqualTo("amount", "total")
        .isGreaterThan("total", "amount")
        .isGreaterThanOrEqualTo("total", "amount")
        .hasApproxCountDistinct("id", gte(4.0))
    )
    warning_check = Check(CheckLevel.Warning, "golden warning check").isComplete("note")
    builder = VerificationRunBuilder(None, None).addCheck(error_check).addCheck(warning_check)
    msg = builder._build_message()
    msg.input_relation = input_relation()
    return msg.SerializeToString()


def build_analysis_request() -> bytes:
    # One analyzer per Analyzer arm, in field-number order.
    analyzers = [
        Size(where="amount > 15"),
        Completeness("note"),
        Mean("amount"),
        Sum("amount"),
        StandardDeviation("amount"),
        Minimum("amount"),
        Maximum("amount"),
        MinLength("name"),
        MaxLength("name"),
        ApproxCountDistinct("id"),
        Entropy("status"),
        DataType("name"),
        Uniqueness(["id", "line_no"]),
        Distinctness(["status"]),
        UniqueValueRatio(["status"]),
        CountDistinct(["status"]),
        MutualInformation(["status", "line_no"]),
        Correlation("amount", "total"),
        ApproxQuantile("amount", 0.5),
        ApproxQuantiles("amount", [0.25, 0.75], relative_error=0.0),
        Histogram("status", max_detail_bins=10),
        Compliance("amount below total", "amount < total", columns=["amount", "total"]),
        PatternMatch("email", r"@example\.com$"),
    ]
    builder = AnalysisRunBuilder(None, None)
    for analyzer in analyzers:
        builder.addAnalyzer(analyzer)
    msg = builder._build_message()
    msg.input_relation = input_relation()
    return msg.SerializeToString()


def build_column_profiler_request() -> bytes:
    builder = (
        ColumnProfilerRunBuilder(None, None)
        .restrictToColumns(["id", "name", "status", "amount"])
        .withLowCardinalityHistogramThreshold(5)
        .withKLLProfiling()
        .setKLLParameters(KLLParameters(sketch_size=1024, shrinking_factor=0.5, num_buckets=10))
        .setPredefinedTypes({"id": DataTypeInstances.String})
    )
    msg = builder._build_profiler_message()
    msg.input_relation = input_relation()
    return msg.SerializeToString()


def build_constraint_suggestion_request() -> bytes:
    builder = ConstraintSuggestionRunBuilder(None, None)
    for rules in (Rules.DEFAULT, Rules.STRING, Rules.NUMERICAL, Rules.COMMON, Rules.EXTENDED):
        builder.addConstraintRules(rules)
    builder = (
        builder.restrictToColumns(["id", "status", "amount"])
        .withLowCardinalityHistogramThreshold(5)
        .setPredefinedTypes({"id": "Integral"})
        .useTrainTestSplitWithTestsetRatio(0.5, seed=0)
    )
    msg = builder._build_suggestion_message()
    msg.input_relation = input_relation()
    return msg.SerializeToString()


GOLDEN_REQUESTS = {
    "verification": build_verification_request,
    "analysis": build_analysis_request,
    "column_profiler": build_column_profiler_request,
    "constraint_suggestion": build_constraint_suggestion_request,
}


def encoded(build) -> str:
    return base64.b64encode(build()).decode() + "\n"


def test_builders_produce_the_golden_bytes():
    for name, build in GOLDEN_REQUESTS.items():
        golden = (GOLDEN_DIR / f"{name}.b64").read_text()
        assert encoded(build) == golden, f"{name} request differs from tests/v2/golden/{name}.b64"


if __name__ == "__main__":
    if sys.argv[1:] != ["--write"]:
        sys.exit("usage: python tests/v2/test_wire_golden.py --write")
    GOLDEN_DIR.mkdir(exist_ok=True)
    for name, build in GOLDEN_REQUESTS.items():
        (GOLDEN_DIR / f"{name}.b64").write_text(encoded(build))
        print(f"wrote {GOLDEN_DIR / name}.b64")
