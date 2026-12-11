import json
import zipfile
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest
from snakemake.exceptions import WorkflowError

from snakemake_report_plugin_rocrate import ReportSettings
from snakemake_report_plugin_rocrate.jsonld import as_list
from snakemake_report_plugin_rocrate.models import CrateFile, ProvenanceResult
from snakemake_report_plugin_rocrate.provenance_files import FileProvenanceHelpers
from snakemake_report_plugin_rocrate.provenance_graph import ProvenanceGraphHelpers
from snakemake_report_plugin_rocrate.rocrate_builder import ProvenanceRunCrateBuilder
from snakemake_report_plugin_rocrate.validator import validate_rocrate


def test_spdx_license_has_description() -> None:
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    builder._apply_license()

    license_id = "http://spdx.org/licenses/CC-BY-4.0"
    assert builder.crate.root_dataset["license"]["@id"] == license_id
    license_node = builder.crate.get(license_id)
    assert license_node.properties()["description"] == (
        "Creative Commons Attribution 4.0 International (SPDX identifier: CC-BY-4.0)."
    )


def test_agent_email_is_recorded_as_contact_point() -> None:
    orcid = "https://orcid.org/0000-0001-6121-5409"
    settings = ReportSettings(
        researcher_orcid=orcid,
        researcher_name="Tim Luckett",
        agent_orcid=orcid,
        agent_name="Tim Luckett",
        agent_email="tim.luckett@uts.edu.au",
    )
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=settings)
    builder._apply_responsibility_metadata()

    agent = builder._add_agent()

    assert agent.id == orcid
    assert agent.properties()["contactPoint"] == {"@id": "mailto:tim.luckett@uts.edu.au"}
    assert builder.crate.get("mailto:tim.luckett@uts.edu.au").properties() == {
        "@id": "mailto:tim.luckett@uts.edu.au",
        "@type": "ContactPoint",
        "name": "Tim Luckett",
        "email": "tim.luckett@uts.edu.au",
        "identifier": "tim.luckett@uts.edu.au",
        "url": orcid,
    }
    assert builder.crate.root_dataset["author"]["@id"] == orcid


def test_organization_email_is_recorded_as_contact_point() -> None:
    organization_id = "https://ror.org/04vnq7t77"
    settings = ReportSettings(
        organization_ror=organization_id,
        organization_name="University of Stuttgart",
        organization_url="https://www.uni-stuttgart.de/en/",
        organization_email="poststelle@uni-stuttgart.de",
    )
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=settings)

    builder._apply_responsibility_metadata()

    organization = builder.crate.get(organization_id)
    assert organization.properties()["contactPoint"] == {
        "@id": "mailto:poststelle@uni-stuttgart.de"
    }
    assert builder.crate.get("mailto:poststelle@uni-stuttgart.de").properties() == {
        "@id": "mailto:poststelle@uni-stuttgart.de",
        "@type": "ContactPoint",
        "name": "University of Stuttgart",
        "email": "poststelle@uni-stuttgart.de",
        "identifier": "poststelle@uni-stuttgart.de",
        "url": organization_id,
    }
    assert builder.crate.root_dataset["publisher"]["@id"] == organization_id


def test_agent_email_requires_agent_identity() -> None:
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(),
        settings=ReportSettings(agent_email="tim.luckett@uts.edu.au"),
    )

    with pytest.raises(WorkflowError, match="agent-orcid"):
        builder._add_agent()


def test_snakefile_outside_workdir_is_archived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow_dir = tmp_path / "workflows"
    workflow_dir.mkdir()
    (workflow_dir / "Snakefile").write_text("rule all:\n    input: 'done.txt'\n")
    output_dir = tmp_path / ".test"
    output_dir.mkdir()
    monkeypatch.chdir(output_dir)
    dag = SimpleNamespace(
        workflow=SimpleNamespace(main_snakefile="workflows/Snakefile", rundir=str(tmp_path))
    )

    helper = FileProvenanceHelpers()
    helper.dag = dag
    helper.state = SimpleNamespace(supplemental_files={})
    helper._add_snakefile_supplemental_file()
    snakefile = helper.state.supplemental_files["workflows/Snakefile"]
    assert Path(snakefile.source_path) == workflow_dir / "Snakefile"

    builder = ProvenanceRunCrateBuilder(dag=dag, settings=ReportSettings())
    provenance = ProvenanceResult(
        file_nodes={}, actions={}, methods={}, tools={}, supplemental_files=[snakefile]
    )
    archive_path = Path(builder.write(provenance))
    with zipfile.ZipFile(archive_path) as archive:
        assert archive.read("workflows/Snakefile") == (workflow_dir / "Snakefile").read_bytes()
        graph = {
            entity["@id"]: entity
            for entity in json.loads(archive.read("ro-crate-metadata.json"))["@graph"]
        }
        assert graph["./"]["mainEntity"] == {"@id": "workflows/Snakefile"}


def test_included_snakefiles_are_archived(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    workflow_dir = tmp_path / "workflow"
    rules_dir = workflow_dir / "rules"
    rules_dir.mkdir(parents=True)
    snakefile = workflow_dir / "Snakefile"
    snakefile.write_text('include: "rules/common.smk"\n')
    common = rules_dir / "common.smk"
    common.write_text("rule all:\n    input: 'done.txt'\n")
    output_dir = tmp_path / ".test"
    output_dir.mkdir()
    monkeypatch.chdir(output_dir)
    workflow = SimpleNamespace(
        main_snakefile="workflow/Snakefile",
        rundir=str(tmp_path),
        included=iter(
            [
                SimpleNamespace(get_path_or_uri=lambda **_: "workflow/Snakefile"),
                SimpleNamespace(get_path_or_uri=lambda **_: "workflow/rules/common.smk"),
            ]
        ),
    )
    dag = SimpleNamespace(workflow=workflow)
    helper = FileProvenanceHelpers()
    helper.dag = dag
    helper.state = SimpleNamespace(supplemental_files={})
    helper._add_snakefile_supplemental_file()
    assert Path(helper.state.supplemental_files["workflow/rules/common.smk"].source_path) == common

    builder = ProvenanceRunCrateBuilder(dag=dag, settings=ReportSettings())
    provenance = ProvenanceResult(
        file_nodes={},
        actions={},
        methods={},
        tools={},
        supplemental_files=list(helper.state.supplemental_files.values()),
    )
    with zipfile.ZipFile(builder.write(provenance)) as archive:
        assert archive.read("workflow/rules/common.smk") == common.read_bytes()
        graph = {
            entity["@id"]: entity
            for entity in json.loads(archive.read("ro-crate-metadata.json"))["@graph"]
        }
        assert graph["workflow/rules/common.smk"]["name"] == "common.smk"
        assert graph["workflow/Snakefile"]["name"] == "Snakefile"


def test_data_file_name_uses_basename(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    data_file = Path("results/nested/output.txt")
    data_file.parent.mkdir(parents=True)
    data_file.write_text("result")
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    builder._add_data_files(
        {
            str(data_file): {
                "@id": "local:output",
                "label": str(data_file),
                "source path": str(data_file.resolve()),
            }
        }
    )
    assert builder.crate.get(str(data_file)).properties()["name"] == "output.txt"
    assert builder.crate.get(str(data_file)).properties()["contentSize"] == "6"
    assert builder.crate.get(str(data_file)).properties()["description"] == (
        "Workflow data file: output.txt"
    )


def test_workflow_adds_available_readme_and_source_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    snakefile = Path("Snakefile")
    snakefile.write_text("rule all:\n    input: 'done.txt'\n")
    Path("README.md").write_text("# Workflow\n")
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )

    builder.build(ProvenanceResult(file_nodes={}, actions={}, methods={}, tools={}))

    workflow = builder.crate.get("Snakefile").properties()
    readme = builder.crate.get("README.md").properties()
    assert workflow["contentSize"] == str(snakefile.stat().st_size)
    assert workflow["version"] == f"sha256:{sha256(snakefile.read_bytes()).hexdigest()}"
    assert "url" not in workflow
    assert "url" not in readme
    assert readme["about"] == {"@id": "./"}
    assert readme["encodingFormat"] == "text/markdown"
    assert (
        builder.crate.get(
            "https://bioschemas.org/profiles/ComputationalWorkflow/1.0-RELEASE"
        ).properties()["@type"]
        == "CreativeWork"
    )
    assert builder.crate.get("https://doi.org/10.1093/bioinformatics/bts480") is not None
    language_id = workflow["programmingLanguage"]["@id"]
    assert builder.crate.get(language_id).properties()["url"] == {
        "@id": "https://snakemake.readthedocs.io/"
    }


def test_metadata_only_references_workflow_files_outside_report_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow_dir = tmp_path / "workflow"
    rules_dir = workflow_dir / "rules"
    rules_dir.mkdir(parents=True)
    (workflow_dir / "Snakefile").write_text('include: "rules/common.smk"\n')
    (rules_dir / "common.smk").write_text("rule all:\n    input: 'done.txt'\n")
    output_dir = tmp_path / ".test"
    output_dir.mkdir()
    monkeypatch.chdir(output_dir)
    workflow = SimpleNamespace(
        main_snakefile="workflow/Snakefile",
        rundir=str(tmp_path),
        included=[
            SimpleNamespace(get_path_or_uri=lambda **_: "workflow/Snakefile"),
            SimpleNamespace(get_path_or_uri=lambda **_: "workflow/rules/common.smk"),
        ],
    )
    dag = SimpleNamespace(workflow=workflow)
    helper = FileProvenanceHelpers()
    helper.dag = dag
    helper.copy_external_files = False
    helper.state = SimpleNamespace(supplemental_files={})
    helper._add_snakefile_supplemental_file()
    assert set(helper.state.supplemental_files) == {
        "../workflow/Snakefile",
        "../workflow/rules/common.smk",
    }

    provenance = ProvenanceResult(
        file_nodes={},
        actions={},
        methods={},
        tools={},
        supplemental_files=list(helper.state.supplemental_files.values()),
    )
    builder = ProvenanceRunCrateBuilder(dag=dag, settings=ReportSettings(metadata_only=True))
    builder.write(provenance)
    descriptor = json.loads((output_dir / "ro-crate-metadata.json").read_text())
    graph = {entity["@id"]: entity for entity in descriptor["@graph"]}
    assert graph["./"]["mainEntity"] == {"@id": "../workflow/Snakefile"}
    for path in ("../workflow/Snakefile", "../workflow/rules/common.smk"):
        assert path in graph
        assert (output_dir / path).is_file()
    assert sorted(path.name for path in output_dir.iterdir()) == ["ro-crate-metadata.json"]


def test_rule_script_is_the_rule_instrument(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("rule validate_genome:\n    output: 'genome.fna'\n")
    script = Path("scripts/validate_fasta.py")
    script.parent.mkdir()
    script.write_text("print('validate')\n")
    provenance = ProvenanceResult(
        file_nodes={},
        actions={
            "validate": {
                "@id": "local:action_1",
                "@type": "action",
                "rule": "validate_genome",
                "script file": str(script),
            }
        },
        methods={},
        tools={},
        supplemental_files=[CrateFile(str(script), str(script), str(script), "text/x-python")],
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )
    archive_path = Path(builder.write(provenance))
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}
    tool_id = graph["#action_1"]["instrument"]["@id"]
    assert tool_id == str(script)
    assert "mainEntity" not in graph[tool_id]
    assert graph[tool_id]["@type"] == ["File", "SoftwareSourceCode"]
    assert graph[tool_id]["programmingLanguage"] == {"@id": "https://www.python.org/"}
    assert graph[tool_id]["version"] == f"sha256:{sha256(script.read_bytes()).hexdigest()}"
    assert "url" not in graph[tool_id]
    assert graph[tool_id]["contentSize"] == str(script.stat().st_size)
    assert builder.crate.get("https://www.python.org/").properties()["@type"] == (
        "ComputerLanguage"
    )
    assert not any(entity_id.startswith("#rule-tool-validate_genome") for entity_id in graph)
    with zipfile.ZipFile(archive_path) as archive:
        assert archive.read(str(script)) == script.read_bytes()


def test_configfile_is_packaged_as_workflow_build_instructions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text('configfile: "config/config.yaml"\n')
    config = Path("config/config.yaml")
    config.parent.mkdir()
    config.write_text("samples: 2\n")
    dag = SimpleNamespace(
        workflow=SimpleNamespace(main_snakefile="Snakefile", configfiles=[str(config)])
    )
    helper = FileProvenanceHelpers()
    helper.dag = dag
    helper.copy_external_files = True
    helper.state = SimpleNamespace(supplemental_files={})
    config_files = helper._add_configfiles()
    provenance = ProvenanceResult(
        file_nodes={},
        actions={},
        methods={},
        tools={},
        supplemental_files=list(helper.state.supplemental_files.values()),
        config_files=config_files,
    )
    builder = ProvenanceRunCrateBuilder(dag=dag, settings=ReportSettings())
    archive_path = Path(builder.write(provenance))
    with zipfile.ZipFile(archive_path) as archive:
        assert archive.read("config/config.yaml") == config.read_bytes()
        graph = {
            entity["@id"]: entity
            for entity in json.loads(archive.read("ro-crate-metadata.json"))["@graph"]
        }
    assert graph["Snakefile"]["buildInstructions"] == {"@id": "config/config.yaml"}
    assert graph["config/config.yaml"]["encodingFormat"] == "application/yaml"
    assert "url" not in graph["config/config.yaml"]
    assert graph["config/config.yaml"]["conformsTo"] == {
        "@id": "https://conda.io/projects/conda/en/latest/user-guide/tasks/manage-environments.html#create-env-file-manually"
    }


@pytest.mark.parametrize("with_tool", [True, False])
@pytest.mark.parametrize("workflow_first", [True, False])
def test_workflow_boundary_and_tool_parameters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, with_tool: bool, workflow_first: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("rule all:\n    input: 'final.txt'\n")
    files = ["source.txt", "shared.txt", "middle.txt", "final.txt", "side.txt"]
    for name in files:
        Path(name).write_text(name)

    def action(name: str, inputs: list[str], outputs: list[str]) -> dict:
        return {
            "@id": f"local:{name}",
            "@type": "action",
            "rule": name,
            "has input": [{"@id": f"local:{value}"} for value in inputs],
            "has output": [{"@id": f"local:{value}"} for value in outputs],
        }

    jobs = {
        "first": action("first", ["source.txt", "shared.txt"], ["middle.txt", "side.txt"]),
        "second": action("second", ["middle.txt", "shared.txt"], ["final.txt"]),
    }
    workflow = {"workflow": action("action_workflow_run", [], [])}
    provenance = ProvenanceResult(
        file_nodes={name: {"@id": f"local:{name}", "label": name} for name in files},
        actions=(workflow | jobs) if workflow_first else (jobs | workflow),
        methods={},
        tools={"tool": {"@id": "local:tool", "label": "solver"}} if with_tool else {},
    )
    Path("README.md").write_text("# Workflow\n")
    provenance.supplemental_files.append(
        CrateFile("README.md", "README.md", "README.md", "text/x-markdown")
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )
    builder.build(provenance)
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}
    assert "https://snakemake.readthedocs.io/" in graph
    assert "#snakemake-rule-executor" not in graph

    def ids(entity_id: str, property_name: str) -> list[str]:
        return [ref["@id"] for ref in as_list(graph[entity_id].get(property_name))]

    def names(entity_id: str, direction: str) -> list[str]:
        return [graph[ref]["name"] for ref in ids(entity_id, direction)]

    assert names("Snakefile", "input") == ["source.txt", "shared.txt"]
    assert names("Snakefile", "output") == [
        "workflow.action_workflow_run.output.1",
        "workflow.action_workflow_run.output.2",
    ]
    assert ids("#action_workflow_run", "object") == ["source.txt", "shared.txt"]
    assert ids("#action_workflow_run", "result") == ["side.txt", "final.txt"]
    first_tool = ids("#first", "instrument")[0]
    second_tool = ids("#second", "instrument")[0]
    assert first_tool != second_tool
    assert names(first_tool, "input") == ["first.input.1", "first.input.2"]
    assert names(second_tool, "input") == ["second.input.1", "second.input.2"]
    assert names(first_tool, "output") == ["first.output.1", "first.output.2"]
    assert names(second_tool, "output") == ["second.output.1"]
    assert isinstance(graph[first_tool]["input"], list)
    assert graph[second_tool]["output"] == {"@id": ids(second_tool, "output")[0]}
    assert ids("Snakefile", "hasPart") == [first_tool, second_tool]
    assert ids("#first", "result") == ["middle.txt", "side.txt"]
    assert ids("#second", "object") == ["middle.txt", "shared.txt"]
    assert not set(ids("Snakefile", "input")) & set(ids(first_tool, "input"))
    for owner in ["Snakefile", first_tool, second_tool]:
        for direction in ["input", "output"]:
            for parameter_id in ids(owner, direction):
                assert any(parameter_id in ids(file_id, "exampleOfWork") for file_id in files)
    assert provenance.actions["workflow"]["has input"] == []
    assert graph["README.md"]["encodingFormat"] == "text/markdown"
    assert graph["README.md"]["about"] == {"@id": "./"}
    if "#snakemake-organize-action" in graph:
        assert {"@id": "#snakemake-organize-action"} not in as_list(
            graph["./"].get("mentions")
        )
    assert graph["Snakefile"]["conformsTo"] == {
        "@id": "https://bioschemas.org/profiles/ComputationalWorkflow/1.0-RELEASE"
    }
    for entity in graph.values():
        if entity.get("@type") == "SoftwareApplication":
            assert entity["@id"].startswith(("https://", "http://", "#rule-tool-"))
            assert not ({"version", "softwareVersion"} <= entity.keys())
    if not with_tool and workflow_first:
        archive_path = tmp_path / "profile-05.zip"
        builder.crate.write_zip(archive_path)
        validate_rocrate(archive_path)


def test_metadata_only_writes_only_the_json_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("rule all:\n    input: 'final.txt'\n")
    for name in ("source.txt", "final.txt"):
        Path(name).write_text(name)

    def action(name: str, inputs: list[str], outputs: list[str]) -> dict:
        return {
            "@id": f"local:{name}",
            "@type": "action",
            "rule": name,
            "has input": [{"@id": f"local:{value}"} for value in inputs],
            "has output": [{"@id": f"local:{value}"} for value in outputs],
        }

    files = ["source.txt", "final.txt"]
    provenance = ProvenanceResult(
        file_nodes={name: {"@id": f"local:{name}", "label": name} for name in files},
        actions={
            "workflow": action("action_workflow_run", [], []),
            "first": action("first", ["source.txt"], ["final.txt"]),
        },
        methods={},
        tools={"tool": {"@id": "local:tool", "label": "solver"}},
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(metadata_only=True, main_tool="solver"),
    )
    crate_path = Path(builder.write(provenance))

    assert crate_path == tmp_path
    metadata_path = crate_path / "ro-crate-metadata.json"
    assert metadata_path.is_file()
    # No data files are copied: only the original workflow files plus the
    # descriptor remain, and no temporary external workspace is created.
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "Snakefile",
        "final.txt",
        "ro-crate-metadata.json",
        "source.txt",
    ]
    descriptor = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert "@context" in descriptor
    assert "@graph" in descriptor
    graph_ids = {node["@id"] for node in descriptor["@graph"]}
    assert "ro-crate-metadata.json" in graph_ids
    assert "Snakefile" in graph_ids
    assert "final.txt" in graph_ids
    # Every file descriptor's relative path resolves against the crate root.
    for file_name in ("Snakefile", "source.txt", "final.txt"):
        assert (tmp_path / file_name).is_file()


def test_timestamps_use_validator_compatible_milliseconds() -> None:
    assert ProvenanceGraphHelpers()._get_time_str(0) == "1970-01-01T00:00:00.000+00:00"


def test_single_step_tool_is_not_a_singleton_array() -> None:
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(),
        settings=ReportSettings(),
        rules={"first": SimpleNamespace(name="first", source="run first")},
    )
    builder._add_how_to_steps("#fallback", {"first": ["#tool-first"]})
    step = builder.crate.get("#how-to-step-first")
    assert step.properties()["workExample"] == {"@id": "#tool-first"}


def test_single_tool_input_is_not_an_array() -> None:
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    tool_id = builder._ensure_default_software_application()
    first = builder._add_formal_parameter("input", "simulate_reads", "fasta", True, "tool", tool_id)
    tool = builder.crate.get(tool_id)
    assert tool.properties()["input"] == {"@id": first.id}

    second = builder._add_formal_parameter(
        "input", "simulate_reads", "reference", True, "tool", tool_id
    )
    assert tool.properties()["input"] == [{"@id": first.id}, {"@id": second.id}]


def test_action_with_one_object_uses_single_reference() -> None:
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    action = {"@id": "local:action_1", "@type": "action"}
    single = builder._add_action(
        action, "#action_1", [{"@id": "input.txt"}], [], {}, "#snakemake", None
    )
    multiple = builder._add_action(
        action,
        "#action_2",
        [{"@id": "first.txt"}, {"@id": "second.txt"}],
        [],
        {},
        "#snakemake",
        None,
    )

    assert single.properties()["object"] == {"@id": "input.txt"}
    assert multiple.properties()["object"] == [
        {"@id": "first.txt"},
        {"@id": "second.txt"},
    ]


def test_snakemake_is_the_fallback_rule_instrument() -> None:
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    fallback_tool_id = builder._ensure_default_software_application()

    assert fallback_tool_id == "https://snakemake.readthedocs.io/"
    assert builder._instrument_id_for_action("#rule", {}, fallback_tool_id, None) == {
        "@id": "https://snakemake.readthedocs.io/"
    }
    assert builder.crate.get("#snakemake-rule-executor") is None


def test_installed_software_uses_its_url_as_id() -> None:
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    tool_url = "https://conda.anaconda.org/conda-forge/osx-arm64/python-3.12.1.conda"
    ids = builder._add_tools(
        {"python": {"@id": "local:tool-python@3.12.1", "label": "python", "url": tool_url}}
    )

    assert ids == {"local:tool-python@3.12.1": tool_url}
    assert builder.crate.get(tool_url).properties()["url"] == tool_url


def test_packages_with_shared_url_keep_distinct_ids() -> None:
    builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    tools = {
        name: {"@id": f"local:{name}", "label": name, "softwareVersion": "1"}
        for name in ("first", "second")
    }
    for tool in tools.values():
        tool["url"] = "https://example.org/software"

    ids = builder._add_tools(tools)

    assert ids["local:first"] == "https://example.org/software"
    assert ids["local:second"].startswith("https://example.org/software?")
    assert builder.crate.get(ids["local:second"]).properties()["name"] == "second"


def test_each_action_uses_its_own_environment_tool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("rule first:\n    output: 'first.txt'\n")
    provenance = ProvenanceResult(
        file_nodes={},
        actions={
            "workflow": {"@id": "local:action_workflow_run", "@type": "action"},
            "first": {
                "@id": "local:action_1",
                "@type": "action",
                "rule": "first",
                "realizes method": {"@id": "local:method_1"},
                "environment file": "envs/python-311.yaml",
            },
            "second": {
                "@id": "local:action_2",
                "@type": "action",
                "rule": "first",
                "realizes method": {"@id": "local:method_2"},
                "environment file": "envs/python-unpinned.yaml",
            },
        },
        methods={
            "first": {
                "@id": "local:method_1",
                "implemented by": [{"@id": "local:python_311"}],
            },
            "second": {
                "@id": "local:method_2",
                "implemented by": [{"@id": "local:python_315"}],
            },
        },
        tools={
            "python==3.11.17": {
                "@id": "local:python_311",
                "label": "python",
                "softwareVersion": "3.11.17",
            },
            "python==3.15.0": {
                "@id": "local:python_315",
                "label": "python",
                "softwareVersion": "3.15.0",
            },
        },
    )
    rules = {"first": SimpleNamespace(name="first", source="run first")}
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(main_tool="python"),
        rules=rules,
    )
    builder.build(provenance)
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}

    def refs(entity: str, key: str) -> list[str]:
        return [ref["@id"] for ref in as_list(graph[entity].get(key))]

    first_tool = refs("#action_1", "instrument")[0]
    second_tool = refs("#action_2", "instrument")[0]
    assert first_tool == "#rule-tool-first-1"
    assert second_tool == "#rule-tool-first-2"
    assert first_tool != second_tool
    assert refs("#how-to-step-first", "workExample") == [first_tool, second_tool]
    assert isinstance(graph["#how-to-step-first"]["workExample"], list)
    assert refs("Snakefile", "hasPart") == [first_tool, second_tool]
    assert refs(first_tool, "subjectOf") == ["envs/python-311.yaml"]
    assert refs(second_tool, "subjectOf") == ["envs/python-unpinned.yaml"]
    assert [graph[ref]["version"] for ref in refs(first_tool, "softwareRequirements")] == [
        "3.11.17"
    ]
    assert [graph[ref]["version"] for ref in refs(second_tool, "softwareRequirements")] == [
        "3.15.0"
    ]


def test_omitted_main_tool_groups_installed_packages_under_rule_instrument(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("rule first:\n    output: 'first.txt'\n")
    provenance = ProvenanceResult(
        file_nodes={},
        actions={
            "workflow": {"@id": "local:action_workflow_run", "@type": "action"},
            "first": {
                "@id": "local:first",
                "@type": "action",
                "rule": "first",
                "realizes method": {"@id": "local:method"},
            },
        },
        methods={
            "first": {
                "@id": "local:method",
                "implemented by": [
                    {"@id": "local:python"},
                    {"@id": "local:numpy"},
                ],
            }
        },
        tools={
            "python": {"@id": "local:python", "label": "python", "softwareVersion": "3.11"},
            "numpy": {"@id": "local:numpy", "label": "numpy", "softwareVersion": "2.0"},
        },
    )
    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
        rules={"first": SimpleNamespace(name="first", source="run first")},
    )
    builder.build(provenance)
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}

    def refs(entity: str, key: str) -> list[str]:
        return [ref["@id"] for ref in as_list(graph[entity].get(key))]

    instruments = refs("#first", "instrument")
    assert len(instruments) == 1
    assert graph[instruments[0]]["name"] == "Snakemake rule first"
    assert refs("Snakefile", "hasPart") == instruments
    assert refs("#how-to-step-first", "workExample") == instruments
    assert [graph[tool]["name"] for tool in refs(instruments[0], "softwareRequirements")] == [
        "numpy",
        "python",
    ]
    archive_path = tmp_path / "direct-tools.zip"
    builder.crate.write_zip(archive_path)
    validate_rocrate(archive_path)


def test_named_and_positional_slots_across_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from snakemake.iocontainers import Namedlist

    from snakemake_report_plugin_rocrate.provenance_files import FileProvenanceHelpers

    monkeypatch.chdir(tmp_path)
    Path("Snakefile").write_text("")
    helper = FileProvenanceHelpers()
    file_nodes = {}
    actions = {"workflow": {"@id": "local:action_workflow_run", "@type": "action"}}
    for number in (1, 2):
        inputs = Namedlist()
        inputs.extend([f"parameters_{number}.json", "experiment.json"])
        inputs._set_name("parameters", 0)
        outputs = Namedlist()
        outputs.extend([f"summary_{number}.json"])
        outputs._set_name("summary", 0)
        for path in [*inputs, *outputs]:
            Path(path).write_text("")
        helper.dag = SimpleNamespace(
            jobs=[SimpleNamespace(jobid=number, input=inputs, output=outputs)]
        )
        action = {
            "@id": f"local:action_{number}",
            "@type": "action",
            "rule": "simulate",
            "has input": [],
            "has output": [],
        }
        helper._populate_action_files(
            SimpleNamespace(job=SimpleNamespace(jobid=number), rule="simulate"),
            action,
            file_nodes,
        )
        actions[str(number)] = action

    builder = ProvenanceRunCrateBuilder(
        dag=SimpleNamespace(workflow=SimpleNamespace(main_snakefile="Snakefile")),
        settings=ReportSettings(),
    )
    builder.build(ProvenanceResult(file_nodes=file_nodes, actions=actions, methods={}, tools={}))
    graph = {entity.id: entity.properties() for entity in builder.crate.get_entities()}

    def refs(entity: str, key: str) -> list[str]:
        return [ref["@id"] for ref in as_list(graph[entity].get(key))]

    tool_id = refs("#action_1", "instrument")[0]
    assert refs("#action_2", "instrument") == [tool_id]
    tool_inputs = refs(tool_id, "input")
    assert [graph[ref]["name"] for ref in tool_inputs] == ["parameters", "simulate.input.2"]
    assert len(refs(tool_id, "output")) == 1
    assert [graph[ref]["name"] for ref in refs("Snakefile", "input")] == [
        "parameters",
        "experiment.json",
        "parameters_2",
    ]
    assert len(refs("Snakefile", "output")) == 1
    assert refs("#action_workflow_run", "result") == ["summary_1.json", "summary_2.json"]
    for number in (1, 2):
        assert tool_inputs[0] in refs(f"parameters_{number}.json", "exampleOfWork")
        assert refs(f"#action_{number}", "result") == [f"summary_{number}.json"]
    assert len(refs("experiment.json", "exampleOfWork")) == 2
    assert all(graph[ref]["name"] not in file_nodes for ref in tool_inputs)
