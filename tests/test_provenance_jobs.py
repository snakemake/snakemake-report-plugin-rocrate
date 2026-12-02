"""Installed package IDs are readable and stable across job environments."""

from types import SimpleNamespace

from snakemake_report_plugin_rocrate.models import ProvenanceState
from snakemake_report_plugin_rocrate.provenance_jobs import JobMetadataHelpers


def test_tool_ids_include_sanitized_names_and_versions() -> None:
    helper = JobMetadataHelpers()
    helper.state = ProvenanceState()
    packages = {
        "numpy": {"version": "1.26.2"},
        "pkg+cuda": {"version": "2.0+gpu"},
        "a-b": {"version": "1"},
        "a": {"version": "b-1"},
    }
    helper.tool_resolver = SimpleNamespace(installed_packages=lambda _: packages)

    nodes = helper._add_tools(object())

    assert {node["@id"] for node in nodes} == {
        "local:tool-numpy@1.26.2",
        "local:tool-pkg%2Bcuda@2.0%2Bgpu",
        "local:tool-a-b@1",
        "local:tool-a@b-1",
    }


def test_different_versions_have_distinct_ids_and_repeat_jobs_reuse_them() -> None:
    helper = JobMetadataHelpers()
    helper.state = ProvenanceState()
    versions = iter(("3.12.1", "3.13.0", "3.12.1"))
    helper.tool_resolver = SimpleNamespace(
        installed_packages=lambda _: {"python": {"version": next(versions)}}
    )

    first = helper._add_tools(object())[0]
    second = helper._add_tools(object())[0]
    repeated = helper._add_tools(object())[0]

    assert first["@id"] == "local:tool-python@3.12.1"
    assert second["@id"] == "local:tool-python@3.13.0"
    assert repeated is first
