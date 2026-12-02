"""Action identifiers include the executed rule name."""

from types import SimpleNamespace

from rocrate.model.contextentity import ContextEntity

from snakemake_report_plugin_rocrate import ReportSettings
from snakemake_report_plugin_rocrate.models import ProvenanceResult
from snakemake_report_plugin_rocrate.provenance import ProvenanceBuilder
from snakemake_report_plugin_rocrate.rocrate_builder import ProvenanceRunCrateBuilder


def test_job_and_control_action_ids_use_rule_name() -> None:
    job = SimpleNamespace(
        rule="simulate_reads",
        job=SimpleNamespace(jobid=5),
        starttime=0,
        endtime=1,
    )
    provenance_builder = ProvenanceBuilder([], SimpleNamespace(jobs=[], workflow=SimpleNamespace()))
    provenance_builder._add_shell_supplemental_files = lambda _: None
    provenance_builder._populate_action_files = lambda **_: None
    provenance_builder._create_method_node = lambda *_: "local:method"
    provenance_builder._add_snakefile_supplemental_file = lambda: None

    action = provenance_builder._create_action_node(job, {})
    assert action["@id"] == "local:action-simulate_reads-5"
    next_job = SimpleNamespace(
        rule=job.rule,
        job=SimpleNamespace(jobid=6),
        starttime=job.starttime,
        endtime=job.endtime,
    )
    next_action = provenance_builder._create_action_node(next_job, {})
    assert next_action["@id"] == "local:action-simulate_reads-6"

    crate_builder = ProvenanceRunCrateBuilder(dag=SimpleNamespace(), settings=ReportSettings())
    create_action = crate_builder._add_action(
        action,
        "#action-simulate_reads-5",
        [],
        [],
        {},
        "#snakemake",
        None,
    )
    assert create_action.id == "#action-simulate_reads-5"
    assert create_action.properties()["@type"] == "CreateAction"
    crate_builder.crate.add(
        ContextEntity(
            crate_builder.crate,
            "#step-simulate_reads",
            properties={"@type": "HowToStep", "name": "simulate_reads"},
        )
    )
    provenance = ProvenanceResult(
        file_nodes={}, actions={"job": action, "next_job": next_action}, methods={}, tools={}
    )
    control_ids = crate_builder._add_control_actions(provenance, ["#step-simulate_reads"])

    assert control_ids == ["#control-simulate_reads-5", "#control-simulate_reads-6"]
    control = crate_builder.crate.get(control_ids[0]).properties()
    assert control["object"] == {"@id": "#action-simulate_reads-5"}
    assert control["instrument"] == {"@id": "#step-simulate_reads"}
