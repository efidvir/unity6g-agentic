"""The identity a DMO assigns an instance (u6g.names.InstanceName.assigned; [FW] 9.1): derived from the
requester and the request, the same request is the same instance and two requests are two, and the resource
name stays a label value."""

import re

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g.names import LABEL, InstanceName

REQUEST = st.from_regex(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", fullmatch=True)
REQUESTER = st.from_regex(r"[a-z0-9]+(-[a-z0-9]+){0,2}", fullmatch=True)


def test_the_reference_request_is_assigned_its_readable_name() -> None:
    assigned = InstanceName.assigned("tx-1", "example.link-assurance", "aiml-1", "0042")
    assert str(assigned) == "tx-1/example.link-assurance/0042-88e3ed9f"
    assert assigned.resource_name == "tx-1-link-assurance-0042-88e3ed9f"
    other = InstanceName.assigned("tx-1", "example.link-assurance", "aiml-1", "Req_7.B")
    assert other.local_id.startswith("req-7-b-")


@settings(max_examples=200, deadline=None)
@given(requester=REQUESTER, request=REQUEST, other=REQUEST)
def test_fw_9_1_the_same_request_is_the_same_instance_and_two_requests_are_two(
    requester: str, request: str, other: str
) -> None:
    """[FW] 9.1: the DMO assigns the identity; the rule gives one request one instance, every time, and two
    requests of a requester, or one request of two requesters, two instances."""
    first = InstanceName.assigned("tx-1", "example.link-assurance", requester, request)
    assert first == InstanceName.assigned("tx-1", "example.link-assurance", requester, request)
    assert InstanceName.parse(str(first)) == first and len(first.resource_name) <= LABEL
    if other != request:
        assert first != InstanceName.assigned("tx-1", "example.link-assurance", requester, other)
    assert first != InstanceName.assigned("tx-1", "example.link-assurance", f"{requester}-x", request)


def test_a_name_whose_resource_name_cannot_be_a_label_value_is_refused() -> None:
    shortened = InstanceName.assigned("tx-1", "org.example." + "a" * 40, "aiml-1", "a-long-request-identity")
    assert len(shortened.resource_name) <= LABEL and re.fullmatch(r"a-long-r-[0-9a-f]{8}", shortened.local_id)
    with pytest.raises(ValueError, match="longer than 63 characters"):
        InstanceName.assigned("tx-1", "org.example." + "a" * 60, "aiml-1", "0042")
