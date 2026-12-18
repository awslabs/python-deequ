# -*- coding: utf-8 -*-
"""
Golden wire-format test shared with awslabs/deequ.

The bytes below are a DeequVerificationRelation built by pydeequ's public Check and
analyzer builders over a Range(0, 10) input. Deequ's
DeequRelationPluginTransformTest decodes and runs the same bytes, so a change to
the wire format on either side fails a test in both repos. If a change is
intended, regenerate the bytes and update both tests together.
"""

import base64

from pyspark.sql.connect.proto import relations_pb2

from pydeequ.v2 import Check, CheckLevel
from pydeequ.v2.analyzers import Size
from pydeequ.v2.predicates import between, eq, gte
from pydeequ.v2.proto import verification_pb2

GOLDEN_VERIFICATION_REQUEST = (
    "Cgh6BggAEAoYARKBAQgBEgZnb2xkZW4aEXIPCg1SCwgBEQAAAAAAACRAGgZSBAoCaWQaJgoPbW9z"
    "dGx5IGNvbXBsZXRlWhMKAmlkEg1SCwgEEc3MzMzMzOw/GhwKCnVuaXF1ZSBpZHMSB2lkID49IDCS"
    "AQQKAmlkGhS6AREKAmlkEgtaCREAAAAAAAAiQBoKCgZpZCA+IDRSAA=="
)


def build_golden_request() -> bytes:
    rel = relations_pb2.Relation(range=relations_pb2.Range(start=0, end=10, step=1))
    check = (
        Check(CheckLevel.Error, "golden")
        .hasSize(eq(10))
        .isComplete("id")
        .hasCompleteness("id", gte(0.9), hint="mostly complete")
        .isPrimaryKey("id", hint="unique ids")
        .where("id >= 0")
        .hasMean("id", between(0, 9))
    )
    msg = verification_pb2.DeequVerificationRelation(input_relation=rel.SerializeToString())
    msg.checks.append(check.to_proto())
    msg.required_analyzers.append(Size(where="id > 4").to_proto())
    return msg.SerializeToString()


def test_builders_produce_the_golden_bytes():
    assert base64.b64encode(build_golden_request()).decode() == GOLDEN_VERIFICATION_REQUEST
