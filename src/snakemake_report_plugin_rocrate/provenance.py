"""Collect Snakemake execution data for Provenance Run RO-Crate generation.

The classes in this module transform Snakemake runtime objects, workflow
metadata into a small internal representation consumed by the RO-Crate builder.
"""

import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote, unquote, urlparse

from snakemake.wrapper import get_path as wrapper_source_path
from snakemake.wrapper import get_script as wrapper_script

from snakemake_report_plugin_rocrate.jsonld import (
    JsonLdNode,
    JsonLdNodeMap,
)
from snakemake_report_plugin_rocrate.models import (
    ProvenanceResult,
    ProvenanceState,
)
from snakemake_report_plugin_rocrate.provenance_files import FileProvenanceHelpers
from snakemake_report_plugin_rocrate.provenance_graph import ProvenanceGraphHelpers
from snakemake_report_plugin_rocrate.provenance_jobs import JobMetadataHelpers
from snakemake_report_plugin_rocrate.tool_resolver import ToolResolver
from snakemake_report_plugin_rocrate.utils import get_mime_type


class ProvenanceBuilder(
    FileProvenanceHelpers,
    JobMetadataHelpers,
    ProvenanceGraphHelpers,
):
    """Build an intermediate provenance graph from Snakemake execution data.

    The builder walks completed jobs, derives action, method, file,
    parameter, and tool nodes, and returns a
    :class:`ProvenanceResult` object containing both the assembled JSON-LD
    document and the registries used to build it.
    """

    def __init__(
        self,
        jobs,
        dag,
        external_directory_name: str = "_EXTERNAL",
        copy_external_files: bool = True,
    ):
        """Initialize the builder with Snakemake runtime objects.

        Args:
            jobs: Iterable of Snakemake job records with timing information.
            dag: Snakemake DAG object used to resolve rule inputs, shell
                commands, and conda environments.
            external_directory_name: Working directory name used for copied
                files that live outside the current report directory.
            copy_external_files: When False, files outside the report directory
                are referenced by their path relative to it instead of being
                copied into a temporary workspace. Used by metadata-only mode,
                which must not copy any file.

        Returns:
            None.
        """
        self.jobs = jobs
        self.dag = dag
        self.external_directory_name = external_directory_name
        self.copy_external_files = copy_external_files
        self.state = ProvenanceState()
        self.tool_resolver = ToolResolver()

    def build(self) -> ProvenanceResult:
        """Build the complete intermediate provenance payload.

        Returns:
            ProvenanceResult: Container with the assembled JSON-LD document,
            supporting node registries and supplemental file records.
        """
        self.state = ProvenanceState()
        sorted_jobs = sorted(self.jobs, key=lambda job: job.starttime)
        file_nodes: JsonLdNodeMap = {}
        config_files = self._add_configfiles()

        self._add_workflow_run_action(sorted_jobs)

        for job in sorted_jobs:
            job_label = f"{job.rule}_{job.job.jobid}"
            action_node = self._create_action_node(job, file_nodes)
            self.state.actions[job_label] = action_node

        self._add_precedes_relations()
        return ProvenanceResult(
            file_nodes=file_nodes,
            actions=self.state.actions,
            methods=self.state.methods,
            tools=self.state.tools,
            supplemental_files=list(self.state.supplemental_files.values()),
            config_files=config_files,
            workflow_run_action_id=self.state.workflow_run_action_id,
        )

    def create_external_directory(self):
        """Create a clean workspace for copied external file references.

        Returns:
            None.
        """
        if not self.copy_external_files:
            return
        target_dir = Path(self.external_directory_name)
        if target_dir.exists():
            shutil.rmtree(target_dir)
        target_dir.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def workspace(self) -> Iterator[None]:
        """Provide a temporary workspace lifecycle around provenance work.

        Yields:
            None: Control returns to the caller while the external workspace is
            available.
        """
        self.create_external_directory()
        try:
            yield
        finally:
            self.clean_data()

    def clean_data(self):
        """Remove temporary workspace content and serialized provenance files.

        Returns:
            None.
        """
        if not self.copy_external_files:
            return
        target_dir = Path(self.external_directory_name)
        if target_dir.exists():
            shutil.rmtree(target_dir)

    def _create_action_node(self, job, file_nodes: JsonLdNodeMap) -> JsonLdNode:
        """Create the action node for one executed Snakemake job.

        Args:
            job: Snakemake job record with rule name, job identifier, outputs,
                and timing information.
            file_nodes: Shared registry of already-created file nodes.

        Returns:
            JsonLdNode: Action node with input/output references and a
            linked method node.
        """
        node = {
            "@id": f"local:action-{quote(str(job.rule), safe='')}-{job.job.jobid}",
            "@type": "action",
            "label": f"{job.rule}_{job.job.jobid}",
            "rule": str(job.rule),
            "description": "\n".join(self._job_shell_commands(job)) or f"Execute rule {job.rule}",
            "start time": self._get_time_str(job.starttime),
            "end time": self._get_time_str(job.endtime),
            "has input": [],
            "has output": [],
            "realizes method": [],
            "part of": {"@id": self.state.workflow_run_action_id},
        }
        self._add_shell_supplemental_files(job)
        optional_fields = self._method_optional_fields(job)
        self._populate_action_files(
            job=job,
            node=node,
            file_nodes=file_nodes,
        )
        node["realizes method"] = {"@id": self._create_method_node(job, optional_fields)}
        for environment in self._job_conda_files(job):
            source = getattr(environment, "file", None)
            if source and Path(str(source)).is_file():
                source_path = Path(str(source)).resolve()
                environment_path = self._workflow_resource_destination(source_path)
                if environment_path is None:
                    environment_path = self._copy_external_relative_files(str(source_path))
                    source_path = Path(environment_path)
                self._add_supplemental_file(str(source_path), environment_path, "application/yaml")
                node["environment file"] = environment_path
        self._add_snakefile_supplemental_file()
        dag_job = next((item for item in self.dag.jobs if item.jobid == job.job.jobid), None)
        if dag_job is not None:
            self._add_execution_metadata(node, dag_job)
        return node

    def _add_execution_metadata(self, node: JsonLdNode, dag_job) -> None:
        """Identify the single execution directive of a Snakemake rule."""
        rule = dag_job.rule
        for kind in ("script", "notebook", "cwl", "wrapper", "template_engine", "shell"):
            value = getattr(rule, "shellcmd" if kind == "shell" else kind, None)
            if value is None:
                continue
            node["execution kind"] = kind
            if kind in {"script", "notebook", "cwl"}:
                source = dag_job._path_to_source_file(value)
                location = source.get_path_or_uri(secret_free=False)
                parsed = urlparse(location)
                if parsed.scheme and parsed.scheme != "file":
                    node["implementation url"] = source.get_path_or_uri(secret_free=True)
                    return
                path = Path(unquote(parsed.path) if parsed.scheme == "file" else location)
                if not path.is_absolute() and not path.is_file():
                    rundir = getattr(self.dag.workflow, "rundir", None)
                    if rundir is not None and (Path(rundir) / path).is_file():
                        path = Path(rundir) / path
                if path.is_file():
                    path = path.resolve()
                    destination = self._workflow_resource_destination(path)
                    if destination is None:
                        destination = self._copy_external_relative_files(str(path))
                    encoding = "text/x-python" if kind == "script" else get_mime_type(str(path))
                    self._add_supplemental_file(str(path), destination, encoding)
                    node["implementation file"] = destination
                    if kind == "script":
                        node["script file"] = destination
            elif kind == "wrapper":
                settings = getattr(self.dag.workflow, "workflow_settings", None)
                prefix = getattr(settings, "wrapper_prefix", None)
                source = wrapper_source_path(str(value), prefix=prefix)
                sourcecache = getattr(self.dag.workflow, "sourcecache", None)
                if sourcecache is not None:
                    resolved = wrapper_script(str(value), sourcecache, prefix=prefix)
                    if not isinstance(resolved, dict):
                        source = resolved
                node["implementation url"] = source.get_path_or_uri(secret_free=True)
                node["execution detail"] = str(value)
            else:
                node["execution detail"] = str(value)
            return
        if getattr(rule, "run_func", None) is not None:
            node["execution kind"] = "run"
            source = getattr(rule, "run_func_src", None)
            if source:
                node["execution detail"] = str(source)

    def _create_method_node(self, job, optional_fields: JsonLdNode) -> str:
        """Create and register the method node backing one action.

        Args:
            job: Job whose rule name and identifier determine the method label
                and identifier.
            optional_fields: Additional method properties to merge into the
                created node.

        Returns:
            str: Local identifier of the created method node.
        """
        method_id = f"local:method_{job.rule}_{job.job.jobid}"
        self.state.methods[method_id] = {
            "@id": method_id,
            "@type": "method",
            "label": f"{job.rule}_{job.job.jobid}",
            **optional_fields,
        }
        return method_id
