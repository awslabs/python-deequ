# -*- coding: utf-8 -*-
"""
Unit tests for PyDeequ V2 Spark Connect module.

These tests verify the Python client API works correctly without requiring a
Spark session. They cover protobuf serialization of predicates, checks, and
analyzers (oneof arms throughout, including the Predicate-level
Comparison/Range split).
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
    (Range checks use the Predicate's `range` arm.)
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


class TestCheckLevels(unittest.TestCase):
    """Check levels map by value, so a wrong level can't turn into Warning."""

    def test_levels_from_v2_and_1x_enums_and_strings(self):
        from pydeequ.checks import CheckLevel as LegacyCheckLevel
        from pydeequ.v2.proto import deequ_connect_pb2 as proto

        for level in (CheckLevel.Error, LegacyCheckLevel.Error, "Error"):
            self.assertEqual(Check(level, "x").to_proto().level, proto.CheckLevel.CHECK_LEVEL_ERROR)
        for level in (CheckLevel.Warning, LegacyCheckLevel.Warning, "Warning"):
            self.assertEqual(Check(level, "x").to_proto().level, proto.CheckLevel.CHECK_LEVEL_WARNING)

    def test_unknown_levels_raise(self):
        for level in (None, "error", 1, "Critical"):
            with self.assertRaises(ValueError):
                Check(level, "x")


class TestListParameters(unittest.TestCase):
    """A plain string passed for a list of names raises instead of being split."""

    def test_check_list_parameters_reject_a_string(self):
        calls = [
            lambda c: c.areComplete("name"),
            lambda c: c.haveCompleteness("name", gte(0.5)),
            lambda c: c.hasUniqueness("name", eq(1)),
            lambda c: c.areUnique("name"),
            lambda c: c.isPrimaryKey("id", "line_no"),
            lambda c: c.hasDistinctness("name", eq(1)),
            lambda c: c.hasUniqueValueRatio("name", eq(1)),
            lambda c: c.isContainedIn("status", "active"),
            lambda c: c.satisfies("amount > 0", "positive", columns="amount"),
        ]
        for call in calls:
            with self.assertRaises(TypeError):
                call(Check(CheckLevel.Error, "x"))

    def test_lists_are_sent_as_given(self):
        msg = (
            Check(CheckLevel.Error, "x")
            .isPrimaryKey("id", ["line_no"])
            .satisfies("amount > 0", "positive", columns=["amount"])
            .to_proto()
        )
        self.assertEqual(list(msg.constraints[0].is_primary_key.additional_columns), ["line_no"])
        self.assertEqual(list(msg.constraints[1].satisfies.columns), ["amount"])

    def test_runner_list_parameters_reject_a_string(self):
        from pydeequ.v2.profiles import ColumnProfilerRunBuilder
        from pydeequ.v2.suggestions import ConstraintSuggestionRunBuilder

        for builder in (ColumnProfilerRunBuilder(None, None), ConstraintSuggestionRunBuilder(None, None)):
            with self.assertRaises(TypeError):
                builder.restrictToColumns("name")

    def test_compliance_columns_reject_a_string(self):
        from pydeequ.v2.analyzers import Compliance

        with self.assertRaises(TypeError):
            Compliance("positive", "amount > 0", columns="amount").to_proto()


class TestPredefinedTypes(unittest.TestCase):
    """setPredefinedTypes takes type names and pydeequ 1.x DataTypeInstances."""

    def test_enum_members_become_names(self):
        from pydeequ.analyzers import DataTypeInstances
        from pydeequ.v2.profiles import ColumnProfilerRunBuilder
        from pydeequ.v2.suggestions import ConstraintSuggestionRunBuilder

        profiler = ColumnProfilerRunBuilder(None, None).setPredefinedTypes(
            {"a": DataTypeInstances.Integral, "b": "Fractional"}
        )
        sent = dict(profiler._build_profiler_message().predefined_types)
        self.assertEqual(sent, {"a": "Integral", "b": "Fractional"})
        suggestions = ConstraintSuggestionRunBuilder(None, None).setPredefinedTypes(
            {"a": DataTypeInstances.Unknown}
        )
        self.assertEqual(dict(suggestions._build_suggestion_message().predefined_types), {"a": "Unknown"})

    def test_non_string_types_raise(self):
        from pydeequ.v2.profiles import ColumnProfilerRunBuilder

        for types in ({"a": 1}, {"a": None}, {1: "String"}):
            with self.assertRaises(TypeError):
                ColumnProfilerRunBuilder(None, None).setPredefinedTypes(types)


class TestRemovedOptions(unittest.TestCase):
    """Options that had no effect in 2.0 aren't offered."""

    def test_verification_has_no_required_analyzers(self):
        from pydeequ.v2.proto import verification_pb2
        from pydeequ.v2.verification import VerificationRunBuilder

        self.assertFalse(hasattr(VerificationRunBuilder, "addAnalyzer"))
        fields = verification_pb2.DeequVerificationRelation.DESCRIPTOR.fields_by_name
        self.assertNotIn("required_analyzers", fields)

    def test_suggestions_have_no_kll_options(self):
        from pydeequ.v2.proto import constraint_suggestion_pb2
        from pydeequ.v2.suggestions import ConstraintSuggestionRunBuilder

        self.assertFalse(hasattr(ConstraintSuggestionRunBuilder, "withKLLProfiling"))
        self.assertFalse(hasattr(ConstraintSuggestionRunBuilder, "setKLLParameters"))
        fields = constraint_suggestion_pb2.DeequConstraintSuggestionRelation.DESCRIPTOR.fields_by_name
        self.assertNotIn("enable_kll_profiling", fields)
        self.assertNotIn("kll_parameters", fields)


class TestGeneratedStubs(unittest.TestCase):
    """The stubs live under pydeequ.v2.proto, with path-qualified descriptor names."""

    def test_messages_pickle(self):
        import pickle

        msg = Check(CheckLevel.Error, "x").isComplete("id").to_proto()
        self.assertEqual(type(msg).__module__, "pydeequ.v2.proto.verification_pb2")
        self.assertEqual(pickle.loads(pickle.dumps(msg)), msg)

    def test_descriptor_file_names_are_path_qualified(self):
        from pydeequ.v2.proto import (
            analysis_pb2,
            column_profiler_pb2,
            common_pb2,
            constraint_suggestion_pb2,
            verification_pb2,
        )

        modules = (analysis_pb2, column_profiler_pb2, common_pb2, constraint_suggestion_pb2, verification_pb2)
        for module in modules:
            name = module.DESCRIPTOR.name
            self.assertTrue(name.startswith("com/amazon/deequ/connect/v1/"), name)
