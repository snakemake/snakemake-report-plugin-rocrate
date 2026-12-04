"""Rule execution directives become provenance implementations."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from snakemake_report_plugin_rocrate import ReportSettings
from snakemake_report_plugin_rocrate.jsonld import as_list
from snakemake_report_plugin_rocrate.models import CrateFile, ProvenanceResult
from snakemake_report_plugin_rocrate.provenance import ProvenanceBuilder
from snakemake_report_plugin_rocrate.rocrate_builder import ProvenanceRunCrateBuilder
from snakemake_report_plugin_rocrate.validator import validate_rocrate


@pytest.mark.parametrize("kind", ["script", "notebook", "cwl"])
def test_file_backed_execution_directive_is_packaged(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    suffix = {"script": ".py", "notebook": ".ipynb", "cwl": ".cwl"}[kind]
    source = Path("workflow") / f"implementation{suffix}"
    source.parent.mkdir()
    source.write_text("implementation")
    rule = SimpleNamespace(**{kind: str(source)})
    dag_job = SimpleNamespace(
        rule=rule,
        _path_to_source_file=lambda _: SimpleNamespace(get_path_or_uri=lambda **__: str(source)),
    )
    builder = ProvenanceBuilder([], SimpleNamespace(workflow=SimpleNamespace()))
    node = {}

    builder._add_execution_metadata(node, dag_job)

    assert node["execution kind"] == kind
    assert node["implementation file"] == str(source)
    assert Path(builder.state.supplemental_files[str(source)].source_path) == source.resolve()
    if kind == "script":
        assert node["script file"] == str(source)


@pytest.mark.parametrize(
    ("kind", "value", "expected_detail"),
    [
        ("shell", "tool input > output", "tool input > output"),
        ("template_engine", "jinja2", "jinja2"),
        ("run", "print('done')", "print('done')"),
    ],
)
def test_inline_execution_directive_records_implementation(
    kind: str, value: str, expected_detail: str
) -> None:
    rule = (
        SimpleNamespace(run_func=lambda: None, run_func_src=value)
        if kind == "run"
        else SimpleNamespace(**{"shellcmd" if kind == "shell" else kind: value})
    )
    builder = ProvenanceBuilder([], SimpleNamespace(workflow=SimpleNamespace()))
    node = {}

    builder._add_execution_metadata(node, SimpleNamespace(rule=rule))

    assert node == {"execution kind": kind, "execution detail": expected_detail}


def test_wrapper_execution_directive_records_versioned_source() -> None:
    builder = ProvenanceBuilder([], SimpleNamespace(workflow=SimpleNamespace()))
    node = {}

    builder._add_execution_metadata(
        node, SimpleNamespace(rule=SimpleNamespace(wrapper="v7.6.0/bio/fastqc"))
    )

    assert node == {
        "execution kind": "wrapper",
        "implementation url": "https://raw.githubusercontent.com/snakemake/snakemake-wrappers/v7.6.0/bio/fastqc",
        "execution detail": "v7.6.0/bio/fastqc",
    }


@pytest.mark.parametrize("kind", ["notebook", "cwl"])
def test_file_implementation_is_the_instrument(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("")
    source = Path(f"implementation.{'ipynb' if kind == 'notebook' else 'cwl'}")
    source.write_text("{}")
    provenance = ProvenanceResult(
        file_nodes={},
        actions={
            "workflow": {"@id": "local:action_workflow_run", "@type": "action"},
            "demo": {
                "@id": "local:demo",
                "@type": "action",
                "rule": "demo",
                "execution kind": kind,
                "implementation file": str(source),
            },
        },
        methods={},
        tools={},
        supplemental_files=[CrateFile(str(source), str(source), source.name, "text/plain")],
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )
    archive_path = builder.write(provenance)
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}

    assert graph["#demo"]["instrument"] == {"@id": str(source)}
    assert graph[str(source)]["@type"] == ["File", "SoftwareSourceCode"]
    validate_rocrate(archive_path)


@pytest.mark.parametrize("kind", ["shell", "run", "template_engine"])
def test_inline_implementation_has_one_instrument_with_package_requirements(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("")
    provenance = ProvenanceResult(
        file_nodes={},
        actions={
            "demo": {
                "@id": "local:demo",
                "@type": "action",
                "rule": "demo",
                "execution kind": kind,
                "execution detail": "implementation",
                "realizes method": {"@id": "local:method"},
            }
        },
        methods={"demo": {"@id": "local:method", "implemented by": {"@id": "local:tool"}}},
        tools={"tool": {"@id": "local:tool", "label": "tool", "softwareVersion": "1.0"}},
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )
    builder.build(provenance)
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}

    instrument_id = graph["#demo"]["instrument"]["@id"]
    assert graph[instrument_id]["name"] == f"Snakemake {kind} rule demo"
    assert [ref["@id"] for ref in as_list(graph[instrument_id]["softwareRequirements"])] == [
        "https://anaconda.org/search?q=tool"
    ]


def test_versioned_wrapper_is_one_instrument_and_validates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("")
    source = "https://raw.githubusercontent.com/snakemake/snakemake-wrappers/v7.6.0/bio/fastqc"
    provenance = ProvenanceResult(
        file_nodes={},
        actions={
            "workflow": {"@id": "local:action_workflow_run", "@type": "action"},
            "demo": {
                "@id": "local:demo",
                "@type": "action",
                "rule": "demo",
                "execution kind": "wrapper",
                "implementation url": source,
                "realizes method": {"@id": "local:method"},
            },
        },
        methods={"demo": {"@id": "local:method", "implemented by": {"@id": "local:tool"}}},
        tools={"tool": {"@id": "local:tool", "label": "fastqc", "softwareVersion": "0.12"}},
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )
    archive_path = builder.write(provenance)
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}

    assert graph["#demo"]["instrument"] == {"@id": source}
    assert graph[source]["version"] == "7.6.0"
    assert graph[source]["softwareRequirements"] == [
        {"@id": "https://anaconda.org/search?q=fastqc"}
    ]
    validate_rocrate(archive_path)
