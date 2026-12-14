# -*- coding: utf-8 -*-
"""
Unit tests for PyDeequ V2 Spark Connect module.

These tests verify the Python client API works correctly without requiring a
Spark session. They cover protobuf serialization of predicates, checks, and
analyzers under the Stage 2 schema (oneof arms throughout, including the
Predicate-level Comparison/Range split).
"""

import unittest

from pydeequ.v2 import (
    # Checks
    Check,
    CheckLevel,
    Completeness,
    Mean,
    # Analyzers
    Size,
    between,
    # Predicates
    eq,
    gte,
    is_one,
)


class TestPredicates(unittest.TestCase):
    """Test predicate serialization.

    Hardcoded numeric values detect proto sync issues between deequ (source of
    truth) and python-deequ.

    Expected values from deequ_connect.proto's CompareOp enum:
        COMPARE_OP_UNSPECIFIED = 0, EQ = 1, NE = 2, GT = 3, GE = 4,
        LT = 5, LE = 6
    (BETWEEN was removed in Stage 2 — range checks use the `range` arm.)
    """

    def test_eq_predicate(self):
        p = eq(100)
        msg = p.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "comparison")
        self.assertEqual(msg.comparison.op, 1)  # COMPARE_OP_EQ
        self.assertEqual(msg.comparison.value, 100.0)

    def test_gte_predicate(self):
        p = gte(0.95)
        msg = p.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "comparison")
        self.assertEqual(msg.comparison.op, 4)  # COMPARE_OP_GE
        self.assertEqual(msg.comparison.value, 0.95)

    def test_between_predicate(self):
        p = between(10, 20)
        msg = p.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "range")
        self.assertEqual(msg.range.lower, 10.0)
        self.assertEqual(msg.range.upper, 20.0)

    def test_is_one_predicate(self):
        p = is_one()
        msg = p.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "comparison")
        self.assertEqual(msg.comparison.op, 1)  # COMPARE_OP_EQ
        self.assertEqual(msg.comparison.value, 1.0)


class TestCheckBuilder(unittest.TestCase):
    """Test Check class protobuf building."""

    def test_check_with_constraints(self):
        check = (
            Check(CheckLevel.Error, "Test check")
            .isComplete("id")
            .hasCompleteness("email", gte(0.95))
            .hasSize(eq(100))
        )

        msg = check.to_proto()

        # CHECK_LEVEL_ERROR = 1
        self.assertEqual(msg.level, 1)
        self.assertEqual(msg.description, "Test check")
        self.assertEqual(len(msg.constraints), 3)

        # Each constraint sets exactly one oneof arm.
        self.assertEqual(msg.constraints[0].WhichOneof("body"), "is_complete")
        self.assertEqual(msg.constraints[0].is_complete.column, "id")

        self.assertEqual(msg.constraints[1].WhichOneof("body"), "has_completeness")
        self.assertEqual(msg.constraints[1].has_completeness.column, "email")
        self.assertEqual(
            msg.constraints[1].has_completeness.assertion.comparison.op, 4)  # GE

        self.assertEqual(msg.constraints[2].WhichOneof("body"), "has_size")
        self.assertEqual(msg.constraints[2].has_size.assertion.comparison.op, 1)  # EQ

    def test_check_warning_level(self):
        check = Check(CheckLevel.Warning, "Warning check")
        msg = check.to_proto()
        self.assertEqual(msg.level, 2)  # CHECK_LEVEL_WARNING

    def test_where_raises_without_constraints(self):
        with self.assertRaises(ValueError):
            Check(CheckLevel.Error, "x").where("y = 1")


class TestAnalyzerBuilder(unittest.TestCase):
    """Test Analyzer classes protobuf building."""

    def test_size_analyzer(self):
        analyzer = Size()
        msg = analyzer.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "size")

    def test_completeness_analyzer(self):
        analyzer = Completeness("email")
        msg = analyzer.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "completeness")
        self.assertEqual(msg.completeness.column, "email")

    def test_mean_analyzer(self):
        analyzer = Mean("amount")
        msg = analyzer.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "mean")
        self.assertEqual(msg.mean.column, "amount")

    def test_analyzer_with_where(self):
        analyzer = Size(where="status = 'active'")
        msg = analyzer.to_proto()
        self.assertEqual(msg.WhichOneof("body"), "size")
        self.assertEqual(msg.where, "status = 'active'")


if __name__ == "__main__":
    unittest.main()


class TestSessionGuards(unittest.TestCase):
    """Runners reject inputs that aren't Spark Connect DataFrames."""

    def test_non_connect_dataframe_is_rejected(self):
        from pydeequ.v2 import VerificationSuite
        from pydeequ.v2.verification import AnalysisRunner
        from pydeequ.v2.profiles import ColumnProfilerRunner
        from pydeequ.v2.suggestions import ConstraintSuggestionRunner

        for runner in (VerificationSuite, AnalysisRunner, ColumnProfilerRunner, ConstraintSuggestionRunner):
            with self.assertRaisesRegex(TypeError, "needs a DataFrame from a Spark Connect session"):
                runner(None).onData(object())
