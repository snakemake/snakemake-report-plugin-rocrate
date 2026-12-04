"""Build a Provenance Run RO-Crate from collected Snakemake execution data.

This module converts :class:`~snakemake_report_plugin_rocrate.models.ProvenanceResult`
instances into concrete RO-Crate ZIP archives.
"""

from __future__ import annotations

import os
import platform
import re
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urlparse, urlsplit, urlunsplit
from uuid import NAMESPACE_URL, uuid5

import spdx_license_list
from rocrate.model import ContextEntity, Person
from rocrate.rocrate import ROCrate
from snakemake_interface_common.exceptions import WorkflowError

from snakemake_report_plugin_rocrate.jsonld import (
    JsonLdNodeMap,
    as_list,
    crate_safe_id,
    reference_id,
)
from snakemake_report_plugin_rocrate.models import CrateFile, ProvenanceResult
from snakemake_report_plugin_rocrate.utils import get_mime_type
from snakemake_report_plugin_rocrate.workflow_path import (
    main_snakefile_path,
    workflow_resource_destination,
)

WORKFLOW_RUN_CONTEXT = "https://w3id.org/ro/terms/workflow-run/context"
DEFAULT_PROVENANCE_RUN_CRATE_NAME = "Snakemake Provenance Run"
SNAKEMAKE_URL = "https://snakemake.readthedocs.io/"


def _tool_url_with_key(url: str, key: str, value: str) -> str:
    """Give a tool a distinct absolute URI based on its existing URL."""
    parts = urlsplit(url)
    query = urlencode([*parse_qsl(parts.query, keep_blank_values=True), (key, value)])
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, ""))


def _rule_tool_id(signature: tuple[str, str | None, tuple[str, ...], str | None]) -> str:
    """Mint a stable absolute URI for a rule tool's distinct configuration."""
    return f"urn:uuid:{uuid5(NAMESPACE_URL, repr(signature))}"


def _content_version(path: Path) -> str:
    """Identify an exact source revision when no release version is available."""
    return f"sha256:{sha256(path.read_bytes()).hexdigest()}"


DEFAULT_PROVENANCE_RUN_CRATE_DESCRIPTION = "RO-Crate describing a Snakemake workflow run."


class ProvenanceRunCrateBuilder:
    """Transform collected workflow data into a Provenance Run RO-Crate."""

    def __init__(
        self,
        dag: any,
        settings,
        rules: dict[str, Any] | None = None,
        default_output_stem: str = "ro-crate",
    ):
        """Initialize shared builder configuration and an empty crate.

        Args:
            settings: Snakemake report plugin settings object.
            rules: Mapping of Snakemake rule names to rule records.
            default_output_stem: Default filename stem used when the user does
                not provide an explicit output name.
        """
        self.settings = settings
        self.dag = dag
        self.rules = rules or {}
        self.default_output_stem = default_output_stem
        self.crate = ROCrate(version="1.3")
        self.main_tool_id: str | None = None

    def write(self, provenance: ProvenanceResult) -> str:
        """Build the crate and write it to disk.

        Args:
            provenance: Provenance payload extracted from the workflow run.

        Returns:
            The path to the written ZIP archive, or to the directory that
            contains ``ro-crate-metadata.json`` in metadata-only mode.
        """
        self.build(provenance)
        if getattr(self.settings, "metadata_only", False):
            crate_path = Path.cwd()
            self.crate.metadata.write(crate_path)
            return crate_path
        return self._write_zip()

    def _write_zip(self) -> str:
        """Write the current crate to its resolved output path.

        Returns:
            The output path passed to :meth:`ROCrate.write_zip`.
        """
        crate_path = self._output_path()
        self.crate.write_zip(crate_path)
        return crate_path

    def _output_path(self) -> str:
        """Resolve the output ZIP path for the generated crate.

        Returns:
            The ZIP filename for the generated crate.
        """
        return f"{self._output_dir()}.zip"

    def _output_dir(self) -> str:
        """Resolve the output stem used for the crate name or directory.

        Returns:
            The user-provided filename stem, or the default stem.
        """
        if self.settings.filename:
            return str(self.settings.filename)
        return self.default_output_stem

    def _apply_rocrate_settings(self) -> None:
        """Apply user-provided name, description, and license values.

        Returns:
            None. The method mutates the root dataset metadata in ``self.crate``.
        """
        self.crate.name = self.settings.run_name
        self.crate.description = self.settings.run_description
        self._apply_license()
        self._apply_responsibility_metadata()

    def _apply_license(self) -> None:
        """Apply a URL, free-text value, or expanded SPDX license."""
        run_license = self.settings.run_license or "CC-BY-4.0"
        if run_license not in spdx_license_list.LICENSES:
            self.crate.license = run_license
            return

        license_id = f"http://spdx.org/licenses/{run_license}"
        self.crate.license = {"@id": license_id}
        if not self.crate.get(license_id):
            license_name = spdx_license_list.LICENSES[run_license].name
            self.crate.add(
                ContextEntity(
                    self.crate,
                    license_id,
                    properties={
                        "@type": "CreativeWork",
                        "name": license_name,
                        "description": f"{license_name} (SPDX identifier: {run_license}).",
                    },
                )
            )

    def _apply_responsibility_metadata(self) -> None:
        """Add the optional researcher, affiliation, and publisher entities."""
        researcher_name = self.settings.researcher_name
        researcher_orcid = self.settings.researcher_orcid
        organization_ror = self.settings.organization_ror
        organization_name = self.settings.organization_name
        organization_url = self.settings.organization_url
        organization_email = self.settings.organization_email.strip()
        if not (
            researcher_name
            or researcher_orcid
            or organization_ror
            or organization_name
            or organization_url
            or organization_email
        ):
            return

        organization = None
        if organization_ror or organization_name or organization_url or organization_email:
            organization_properties = {"@type": "Organization"}
            if organization_name:
                organization_properties["name"] = organization_name
            if organization_url:
                organization_properties["url"] = organization_url
            if organization_email:
                contact_id = self._add_contact_point(
                    organization_email, organization_ror or organization_url, organization_name
                )
                organization_properties["contactPoint"] = {"@id": contact_id}
            organization = self.crate.add(
                ContextEntity(
                    self.crate,
                    organization_ror or "#organization",
                    properties=organization_properties,
                )
            )

        author_properties: dict[str, Any] = {}
        if researcher_name:
            author_properties["name"] = researcher_name
        if organization is not None:
            author_properties["affiliation"] = {"@id": organization.id}

        author = None
        if researcher_name or researcher_orcid:
            author = self.crate.add(
                Person(
                    self.crate,
                    researcher_orcid or "#researcher",
                    author_properties,
                )
            )
            self.crate.root_dataset["author"] = author

        if organization is not None:
            self.crate.root_dataset["publisher"] = organization
        elif author is not None:
            self.crate.root_dataset["publisher"] = author

    def _add_supplemental_files(self, provenance: ProvenanceResult) -> None:
        """Add supplemental files gathered during provenance extraction.

        Args:
            provenance: Provenance payload containing supplemental file
                descriptors.

        Returns:
            None. Files are added directly to ``self.crate``.
        """
        implementation_files = {
            action.get("implementation file") or action["script file"]
            for action in provenance.actions.values()
            if action.get("implementation file") or action.get("script file")
        }
        supplemental_files = list(provenance.supplemental_files)
        if not getattr(self.settings, "metadata_only", False) and not any(
            Path(file.dest_path).name.casefold() == "readme.md" for file in supplemental_files
        ):
            workflow = getattr(self.dag, "workflow", None)
            candidates = [Path.cwd() / "README.md"]
            if workflow is not None:
                if (rundir := getattr(workflow, "rundir", None)) is not None:
                    candidates.append(Path(rundir) / "README.md")
                if (snakefile := main_snakefile_path(workflow)) is not None:
                    candidates.append(snakefile.parent / "README.md")
            if readme := next((path for path in candidates if path.is_file()), None):
                supplemental_files.append(
                    CrateFile(str(readme), "README.md", "README.md", "text/markdown")
                )
        for file in supplemental_files:
            file_name = Path(file.dest_path).name
            properties: dict[str, Any] = {
                "name": file_name,
                "encodingFormat": file.encoding_format,
                "contentSize": str(Path(file.source_path).stat().st_size),
                "url": {"@id": file.dest_path},
            }
            if file.dest_path in implementation_files:
                properties["@type"] = ["File", "SoftwareSourceCode"]
                properties["description"] = f"Rule implementation script: {file_name}"
                properties["version"] = _content_version(Path(file.source_path))
                if Path(file.dest_path).suffix.lower() == ".py":
                    properties["programmingLanguage"] = {
                        "@id": "https://www.python.org/"
                    }
            elif file_name.casefold() == "readme.md":
                properties["description"] = "Workflow documentation"
            elif Path(file.dest_path).suffix.lower() in {".yaml", ".yml"}:
                properties["description"] = f"Workflow configuration file: {file_name}"
            else:
                properties["description"] = f"Workflow source file: {file_name}"
            if file_name.casefold() == "readme.md":
                properties["encodingFormat"] = "text/markdown"
                properties["about"] = {"@id": "./"}
            self.crate.add_file(
                file.source_path,
                dest_path=file.dest_path,
                properties=properties,
            )

    def _add_data_files(self, file_nodes: JsonLdNodeMap) -> dict[str, str]:
        """Add file entities and map source node IDs to crate paths.

        Args:
            file_nodes: Mapping from original file paths to provenance file
                nodes.

        Returns:
            A mapping from provenance ``@id`` values to crate file IDs.
        """
        file_id_map: dict[str, str] = {}
        for file_path, file_node in file_nodes.items():
            if Path(file_path).is_absolute():
                raise WorkflowError(
                    f"Data file must have a crate-relative destination: {file_path}"
                )
            source = Path(file_node.get("source path", file_path))
            self.crate.add_file(
                source,
                dest_path=file_path,
                properties={
                    "name": Path(file_path).name,
                    "encodingFormat": get_mime_type(file_path),
                    "contentSize": str(source.stat().st_size),
                    "description": file_node.get("description")
                    or f"Workflow data file: {Path(file_path).name}",
                },
            )
            source_id = file_node.get("@id")
            if source_id:
                file_id_map[source_id] = file_path
        return file_id_map

    def build(self, provenance: ProvenanceResult) -> None:
        """Populate a provenance run crate from extracted provenance data.

        Args:
            provenance: Provenance payload extracted from the workflow run.

        Returns:
            None. The crate is mutated in place.
        """
        self._configure_metadata()
        self._add_supplemental_files(provenance)
        file_id_map = self._add_data_files(provenance.file_nodes)
        tool_id_map = self._add_tools(provenance.tools)
        fallback_tool_id = self._ensure_default_software_application()
        action_tool_ids, rule_tool_ids = self._add_rule_tools(provenance, tool_id_map)
        step_ids = self._add_how_to_steps(fallback_tool_id, rule_tool_ids)
        workflow_id = self._add_workflow(
            fallback_tool_id, step_ids, rule_tool_ids, provenance.config_files
        )
        self._add_actions(
            provenance=provenance,
            file_id_map=file_id_map,
            action_tool_ids=action_tool_ids,
            fallback_tool_id=fallback_tool_id,
            workflow_id=workflow_id,
        )
        self._add_agent_to_workflow_action()
        control_action_ids = self._add_control_actions(provenance, step_ids)
        self._add_organize_action(control_action_ids)
        if control_action_ids:
            self.crate.root_dataset.append_to(
                "mentions", {"@id": "#snakemake-organize-action"}
            )
        self._add_profile_creative_works()
        agent = self._add_agent()
        if agent is not None:
            for entity in self.crate.get_entities():
                if set(as_list(entity.type)) & {"CreateAction", "OrganizeAction"}:
                    entity["agent"] = agent
        self._compact_single_value_properties()

    def _compact_single_value_properties(self) -> None:
        """Represent singleton result and output values in compact JSON-LD form."""
        for entity in self.crate.get_entities():
            for property_name in ("result", "output"):
                values = entity.properties().get(property_name)
                if isinstance(values, list) and len(values) == 1:
                    entity[property_name] = values[0]

    def _configure_metadata(self) -> None:
        """Set metadata fields required by the workflow run profiles.

        Returns:
            None. The method mutates the crate metadata and root dataset.
        """
        self.crate.metadata.extra_contexts.append(WORKFLOW_RUN_CONTEXT)

        self._apply_rocrate_settings()
        self.crate.metadata["conformsTo"] = {"@id": "https://w3id.org/ro/crate/1.3"}
        self.crate.root_dataset.append_to(
            "conformsTo", {"@id": "https://w3id.org/ro/wfrun/process/0.6"}
        )
        self.crate.root_dataset.append_to(
            "conformsTo", {"@id": "https://w3id.org/ro/wfrun/workflow/0.6"}
        )
        self.crate.root_dataset.append_to(
            "conformsTo", {"@id": "https://w3id.org/ro/wfrun/provenance/0.6"}
        )
        self.crate.root_dataset.append_to(
            "conformsTo",
            {"@id": "https://w3id.org/workflowhub/workflow-ro-crate/1.1"},
        )

    def _add_tools(self, tools: dict[str, dict[str, Any]]) -> dict[str, str]:
        """Add tool entities and map source tool IDs to crate IDs.

        Args:
            tools: Provenance tool-node mapping.

        Returns:
            A mapping from provenance tool IDs to crate tool IDs.
        """
        tool_id_map: dict[str, str] = {}
        for tool_node in tools.values():
            source_id = tool_node.get("@id")
            tool_name = str(tool_node.get("label", source_id or "tool"))
            tool_url = tool_node.get("url") or (
                f"https://anaconda.org/search?q={quote(tool_name)}"
            )
            crate_id = tool_url
            if self.crate.get(crate_id):
                # A search URL can describe several installed package versions.
                crate_id = _tool_url_with_key(tool_url, "tool", str(source_id))
            properties = {
                "@type": "SoftwareApplication",
                "name": tool_node.get("label", crate_id),
                "url": tool_url,
            }
            if tool_node.get("softwareVersion"):
                properties["version"] = tool_node["softwareVersion"]
            self.crate.add(
                ContextEntity(
                    self.crate,
                    crate_id,
                    properties=properties,
                )
            )
            if source_id:
                tool_id_map[source_id] = crate_id
        self._configure_main_tool(tools, tool_id_map)
        return tool_id_map

    def _configure_main_tool(
        self,
        tools: dict[str, dict[str, Any]],
        tool_id_map: dict[str, str],
    ) -> None:
        """Validate and remember the preferred installed package, if specified."""
        if not tool_id_map:
            return

        requested_name = self.settings.main_tool.strip()
        matching_ids = [
            tool_id_map[source_id]
            for tool_node in tools.values()
            if (source_id := tool_node.get("@id")) in tool_id_map
            and str(tool_node.get("label", "")).casefold() == requested_name.casefold()
        ]

        if requested_name and not matching_ids:
            available = ", ".join(sorted(tools))
            raise WorkflowError(
                f"Main tool '{requested_name}' was not found. Available tools: {available}."
            )
        self.main_tool_id = matching_ids[0] if matching_ids else None

    def _add_rule_tools(
        self, provenance: ProvenanceResult, tool_id_map: dict[str, str]
    ) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
        """Create a distinct tool for each rule and installed-package set."""
        methods = {
            method["@id"]: method for method in provenance.methods.values() if method.get("@id")
        }
        action_tool_ids: dict[str, list[str]] = {}
        rule_tool_ids: dict[str, list[str]] = {}
        tools_by_signature: dict[tuple[str, str | None, tuple[str, ...], str | None], str] = {}
        for action in provenance.actions.values():
            action_id = crate_safe_id(action.get("@id"))
            if action_id == "#action_workflow_run" or action.get("@type") != "action":
                continue
            rule_name = str(action.get("rule", action_id))
            method_id = reference_id(action.get("realizes method"))
            method = methods.get(method_id, {}) if method_id else {}
            preferred_package = self.settings.main_tool.strip().casefold()
            package_ids = tuple(
                sorted(
                    {
                        tool_id_map[source_id]
                        for ref in as_list(method.get("implemented by"))
                        if (source_id := reference_id(ref)) in tool_id_map
                    },
                    key=lambda package_id: (
                        str(self.crate.get(package_id).properties().get("name", "")).casefold()
                        != preferred_package,
                        package_id,
                    ),
                )
            )
            implementation = (
                action.get("implementation file")
                or action.get("script file")
                or action.get("implementation url")
            )
            if implementation:
                implementation_entity = self.crate.get(implementation)
                if implementation_entity is None and action.get("implementation url"):
                    implementation_entity = self.crate.add(
                        ContextEntity(
                            self.crate,
                            implementation,
                            properties={
                                "@type": "SoftwareApplication",
                                "name": (
                                    f"{Path(urlparse(implementation).path).name} wrapper"
                                    if action.get("execution kind") == "wrapper"
                                    else Path(urlparse(implementation).path).name or rule_name
                                ),
                                "url": implementation,
                                "version": (
                                    match.group(1)
                                    if (
                                        match := re.search(
                                            r"/v?(\d+\.\d+\.\d+)(?:/|$)", implementation
                                        )
                                    )
                                    else "unversioned"
                                ),
                            },
                        )
                    )
                if implementation_entity is not None:
                    if package_ids:
                        existing = as_list(
                            implementation_entity.properties().get("softwareRequirements")
                        )
                        known_ids = {reference_id(ref) for ref in existing}
                        requirements = list(existing)
                        requirements.extend(
                            {"@id": package_id}
                            for package_id in package_ids
                            if package_id not in known_ids
                        )
                        implementation_entity["softwareRequirements"] = requirements
                    environment_file = action.get("environment file")
                    if environment_file:
                        subjects = as_list(implementation_entity.properties().get("subjectOf"))
                        if environment_file not in {reference_id(ref) for ref in subjects}:
                            subjects.append({"@id": environment_file})
                        implementation_entity["subjectOf"] = (
                            subjects[0] if len(subjects) == 1 else subjects
                        )
                    action_tool_ids[action_id] = [implementation]
                    if implementation not in rule_tool_ids.setdefault(rule_name, []):
                        rule_tool_ids[rule_name].append(implementation)
                    continue
            environment_file = action.get("environment file")
            signature = (rule_name, environment_file, package_ids, action.get("execution kind"))
            if signature not in tools_by_signature:
                tool_id = _rule_tool_id(signature)
                properties: dict[str, Any] = {
                    "@type": "SoftwareApplication",
                    "name": (
                        f"Snakemake {action['execution kind']} rule {rule_name}"
                        if action.get("execution kind")
                        else f"Snakemake rule {rule_name}"
                    ),
                    "description": action.get("execution detail")
                    or action.get("description", f"Snakemake rule {rule_name}"),
                    "url": "https://snakemake.readthedocs.io/",
                    "version": version("snakemake"),
                }
                if package_ids:
                    properties["softwareRequirements"] = [
                        {"@id": dependency_id} for dependency_id in package_ids
                    ]
                if environment_file:
                    properties["subjectOf"] = {"@id": environment_file}
                self.crate.add(ContextEntity(self.crate, tool_id, properties=properties))
                tools_by_signature[signature] = tool_id
                rule_tool_ids.setdefault(rule_name, []).append(tool_id)
            action_tool_ids[action_id] = [tools_by_signature[signature]]
        for rule_name, rule in self.rules.items():
            if rule_name in rule_tool_ids:
                continue
            signature = (rule_name, None, (), None)
            tool_id = _rule_tool_id(signature)
            self.crate.add(
                ContextEntity(
                    self.crate,
                    tool_id,
                    properties={
                        "@type": "SoftwareApplication",
                        "name": rule_name,
                        "description": getattr(rule, "source", None),
                        "url": "https://snakemake.readthedocs.io/",
                        "version": version("snakemake"),
                    },
                )
            )
            tools_by_signature[signature] = tool_id
            rule_tool_ids[rule_name] = [tool_id]
        return action_tool_ids, rule_tool_ids

    def _ensure_default_software_application(self) -> str:
        """Add Snakemake as the workflow engine and fallback rule instrument.

        Returns:
            The crate identifier of the Snakemake software entity.
        """
        snakemake_version = version("snakemake")
        engine_id = SNAKEMAKE_URL
        if not self.crate.get(engine_id):
            self.crate.add(
                ContextEntity(
                    self.crate,
                    engine_id,
                    properties={
                        "@type": "SoftwareApplication",
                        "name": "Snakemake",
                        "url": "https://snakemake.readthedocs.io/",
                        "version": snakemake_version,
                    },
                )
            )
        return engine_id

    def _add_actions(
        self,
        provenance: ProvenanceResult,
        file_id_map: dict[str, str],
        action_tool_ids: dict[str, list[str]],
        fallback_tool_id: str,
        workflow_id: str | None,
    ) -> None:
        """Translate actions into RO-Crate action entities.

        Args:
            provenance: Complete provenance payload.
            file_id_map: Mapping from provenance file IDs to crate file IDs.
            action_tool_ids: Mapping from action IDs to their execution tools.
            fallback_tool_id: Crate ID of the fallback software entity.
            workflow_id: Crate ID of the main workflow entity, when present.

        Returns:
            None. Action, value, and parameter entities are added to the crate.
        """
        file_nodes_by_id = {
            file_node["@id"]: file_node
            for file_node in provenance.file_nodes.values()
            if file_node.get("@id")
        }
        action_refs: list[dict[str, str]] = []
        # Preserve first-seen ordering while deduplicating shared file values.
        job_edges = {"has input": {}, "has output": {}}
        for node in provenance.actions.values():
            if (
                node.get("@type") != "action"
                or crate_safe_id(node.get("@id")) == "#action_workflow_run"
            ):
                continue
            for key, refs in job_edges.items():
                for ref in as_list(node.get(key)):
                    if ref_id := reference_id(ref):
                        refs.setdefault(ref_id, ref if isinstance(ref, dict) else {"@id": ref_id})
        workflow_edges = {
            "has input": [
                ref
                for ref_id, ref in job_edges["has input"].items()
                if ref_id not in job_edges["has output"]
            ],
            "has output": [
                ref
                for ref_id, ref in job_edges["has output"].items()
                if ref_id not in job_edges["has input"]
            ],
        }

        input_slots_by_path: dict[str, str] = {}
        for ref in workflow_edges["has input"]:
            ref_id = reference_id(ref)
            if ref_id not in file_nodes_by_id:
                continue
            path = file_nodes_by_id[ref_id]["label"]
            slot = ref.get("parameter slot") if ref.get("parameter named") else None
            base_name = str(slot or Path(path).name)
            name = base_name
            suffix = 2
            while name in input_slots_by_path.values():
                name = f"{base_name}_{suffix}"
                suffix += 1
            input_slots_by_path[path] = name

        for action_node in provenance.actions.values():
            if action_node.get("@type") != "action":
                continue

            action_id = crate_safe_id(action_node.get("@id"))
            instrument_ids = self._instrument_id_for_action(
                action_id=action_id,
                action_tool_ids=action_tool_ids,
                fallback_tool_id=fallback_tool_id,
                workflow_id=workflow_id,
            )
            edges = workflow_edges if action_id == "#action_workflow_run" else action_node
            input_parameters = []
            output_parameters = []

            for direction, source_key, target in (
                ("input", "has input", input_parameters),
                ("output", "has output", output_parameters),
            ):
                self._add_formal_parameters(
                    action_id=action_id,
                    direction=direction,
                    file_refs=as_list(edges.get(source_key)),
                    file_id_map=file_id_map,
                    file_nodes_by_id=file_nodes_by_id,
                    instrument_id=[ref["@id"] for ref in as_list(instrument_ids)],
                    parameter_rule=str(action_node.get("rule", action_id.removeprefix("#"))),
                    target=target,
                    input_slots_by_path=input_slots_by_path,
                )

            self._add_action(
                action_node=action_node,
                action_id=action_id,
                input_parameters=input_parameters,
                output_parameters=output_parameters,
                action_tool_ids=action_tool_ids,
                fallback_tool_id=fallback_tool_id,
                workflow_id=workflow_id,
            )
            action_refs.append({"@id": action_id})

        if action_refs:
            self.crate.root_dataset.append_to("mentions", action_refs)

    def _add_organize_action(
        self,
        control_action_ids: list[str] | None = None,
    ) -> None:
        """Add the action representing orchestration by Snakemake."""
        if not control_action_ids:
            return
        action_id = "#snakemake-organize-action"
        properties: dict[str, Any] = {
            "@type": "OrganizeAction",
            "name": "Snakemake workflow orchestration",
            "instrument": {"@id": SNAKEMAKE_URL},
            "result": {"@id": "#action_workflow_run"},
        }
        create_actions = [
            entity for entity in self.crate.get_entities() if entity.type == "CreateAction"
        ]
        start_times = [
            start_time for action in create_actions if (start_time := action.get("startTime"))
        ]
        end_times = [end_time for action in create_actions if (end_time := action.get("endTime"))]
        if start_times:
            properties["startTime"] = min(start_times)
        if end_times:
            properties["endTime"] = max(end_times)
        if control_action_ids:
            properties["object"] = [
                {"@id": control_action_id} for control_action_id in control_action_ids
            ]
        self.crate.add(
            ContextEntity(
                self.crate,
                action_id,
                properties=properties,
            )
        )

    def _add_agent_to_workflow_action(self) -> None:
        """Link the optional agent to the workflow-run CreateAction."""
        workflow_action = self.crate.get("#action_workflow_run")
        if workflow_action is None:
            return
        agent = self._add_agent()
        if agent is not None:
            workflow_action["agent"] = agent

    def _add_agent(self) -> Person | None:
        """Add the optional person responsible for the workflow run."""
        agent_orcid = str(getattr(self.settings, "agent_orcid", "")).strip()
        agent_name = str(getattr(self.settings, "agent_name", "")).strip()
        agent_email = str(getattr(self.settings, "agent_email", "")).strip()
        if not agent_orcid and not agent_name and not agent_email:
            return None
        if not agent_orcid or not agent_name:
            raise WorkflowError(
                "Both --report-rocrate-agent-orcid and "
                "--report-rocrate-agent-name must be provided together."
            )
        parsed_orcid = urlparse(agent_orcid)
        if parsed_orcid.scheme not in {"http", "https"} or not parsed_orcid.netloc:
            raise WorkflowError("--report-rocrate-agent-orcid must be an HTTP(S) URL.")

        properties: dict[str, Any] = {"name": agent_name}
        if agent_email:
            contact_id = self._add_contact_point(agent_email, agent_orcid, agent_name)
            properties["contactPoint"] = {"@id": contact_id}
        existing_agent = self.crate.get(agent_orcid)
        if existing_agent is not None:
            for key, value in properties.items():
                existing_agent[key] = value
            return existing_agent
        return self.crate.add(Person(self.crate, agent_orcid, properties))

    def _add_contact_point(self, email: str, url: str, name: str) -> str:
        """Add a contact entity for an email address and return its ID."""
        contact_id = f"mailto:{email}"
        if self.crate.get(contact_id) is None:
            properties = {
                "@type": "ContactPoint",
                "name": name or email,
                "email": email,
                "identifier": email,
            }
            if url:
                properties["url"] = url
            self.crate.add(ContextEntity(self.crate, contact_id, properties=properties))
        return contact_id

    def _add_control_actions(
        self,
        provenance: ProvenanceResult,
        step_ids: list[str],
    ) -> list[str]:
        """Link rule execution actions to their matching workflow steps."""
        steps_by_name = {
            str(step["name"]): step_id
            for step_id in step_ids
            if (step := self.crate.get(step_id)) is not None
        }
        step_names = sorted(steps_by_name, key=len, reverse=True)
        control_action_ids = []

        for action_node in provenance.actions.values():
            create_action_id = crate_safe_id(action_node.get("@id"))
            if create_action_id == "#action_workflow_run":
                continue
            action_name = str(action_node.get("label", create_action_id))
            step_name = next(
                (
                    name
                    for name in step_names
                    if action_name == name or action_name.startswith(f"{name}_")
                ),
                None,
            )
            if step_name is None:
                continue

            action_suffix = create_action_id.removeprefix("#action-").removeprefix("#")
            control_action_id = f"#control-{action_suffix}"
            self.crate.add(
                ContextEntity(
                    self.crate,
                    control_action_id,
                    properties={
                        "@type": "ControlAction",
                        "name": f"Control {action_name}",
                        "instrument": {"@id": steps_by_name[step_name]},
                        "object": {"@id": create_action_id},
                    },
                )
            )
            control_action_ids.append(control_action_id)
        return control_action_ids

    def _add_how_to_steps(
        self, fallback_tool_id: str, rule_tool_ids: dict[str, list[str]]
    ) -> list[str]:
        """Add one workflow description step for each Snakemake rule."""
        step_ids = []
        for _, (rule_name, rule) in enumerate(self.rules.items(), start=1):
            step_id = f"#how-to-step-{rule_name}"
            source = getattr(rule, "source", None)
            tools = rule_tool_ids.get(rule_name) or [self.main_tool_id or fallback_tool_id]
            work_examples = [{"@id": tool_id} for tool_id in tools]
            properties: dict[str, Any] = {
                "@type": "HowToStep",
                "name": rule.name or rule_name,
                "description": source,
                "workExample": work_examples[0] if len(work_examples) == 1 else work_examples,
            }
            self.crate.add(
                ContextEntity(
                    self.crate,
                    step_id,
                    properties=properties,
                )
            )
            step_ids.append(step_id)
        return step_ids

    def _add_formal_parameters(
        self,
        action_id: str,
        direction: str,
        file_refs: list[Any],
        file_id_map: dict[str, str],
        file_nodes_by_id: dict[str, dict[str, Any]],
        instrument_id: str | list[str] | None,
        target: list[dict[str, str]],
        parameter_rule: str,
        input_slots_by_path: dict[str, str],
    ) -> None:
        """Create action value and formal parameter entities for an edge list.

        Args:
            action_id: Crate action identifier to which the values belong.
            direction: Parameter direction such as ``input`` or ``output``.
            file_refs: File references taken from provenance action nodes.
            file_id_map: Mapping from provenance file IDs to crate file IDs.
            file_nodes_by_id: File-node lookup keyed by provenance ``@id``.
            instrument_id: Crate ID of the workflow or tool that owns the parameter.
            target: List that receives the generated value references.

        Returns:
            None. Generated references are appended to ``target``.
        """
        for index, file_ref in enumerate(file_refs, start=1):
            file_ref_id = reference_id(file_ref)
            if not file_ref_id:
                continue
            if action_id == "#action_workflow_run" and direction == "input":
                path = file_nodes_by_id.get(file_ref_id, {}).get("label")
                slot = input_slots_by_path.get(path)
                value_ref = {"@id": file_id_map.get(file_ref_id, crate_safe_id(file_ref_id))}
                if slot is not None:
                    parameter = self._add_formal_parameter(
                        direction=direction,
                        rule="workflow",
                        slot=slot,
                        named=True,
                        scope="workflow",
                        instrument_id=instrument_id,
                        additional_type="File",
                    )
                    self._link_action_value_to_parameter(
                        action_id,
                        direction,
                        index,
                        file_ref_id,
                        parameter.id,
                        file_id_map,
                        file_nodes_by_id,
                    )
                target.append(value_ref)
                continue
            metadata = file_ref if isinstance(file_ref, dict) else {}
            rule = metadata.get("parameter rule", parameter_rule)
            slot = metadata.get("parameter slot", str(index))
            named = metadata.get("parameter named", False)
            scope = "workflow" if action_id == "#action_workflow_run" else "tool"
            parameter = self._add_formal_parameter(
                direction=direction,
                rule=rule,
                slot=slot,
                named=named,
                scope=scope,
                instrument_id=instrument_id,
                additional_type="File",
            )
            parameter_id = parameter.id
            value_ref = self._link_action_value_to_parameter(
                action_id=action_id,
                direction=direction,
                index=index,
                file_ref_id=file_ref_id,
                parameter_id=parameter_id,
                file_id_map=file_id_map,
                file_nodes_by_id=file_nodes_by_id,
            )
            target.append(value_ref)

    def _add_formal_parameter(
        self,
        direction: str,
        rule: str,
        slot: str,
        named: bool,
        scope: str,
        instrument_id: str | list[str] | None,
        additional_type: str = "File",
    ) -> Any:
        """Reuse a rule slot across executions, independently of file values."""
        slot_kind = "named" if named else "positional"
        parts = (scope, rule, direction, slot_kind, slot)
        parameter_id = "#parameter/" + "/".join(quote(str(part), safe="") for part in parts)
        parameter = self.crate.get(parameter_id)
        if parameter is None:
            name = slot if named else f"{rule}.{direction}.{slot}"
            if scope == "workflow" and not named:
                name = f"workflow.{rule}.{direction}.{slot}"
            parameter = self.crate.add_formal_parameter(
                name=name,
                additionalType=additional_type,
                identifier=parameter_id,
            )
            del parameter["valueRequired"]
            del parameter["conformsTo"]
        for tool_id in [instrument_id] if isinstance(instrument_id, str) else instrument_id or []:
            instrument = self.crate.get(tool_id)
            if instrument is not None:
                existing = {
                    reference_id(ref) for ref in as_list(instrument.properties().get(direction))
                }
                if parameter.id not in existing:
                    reference = {"@id": parameter.id}
                    if existing:
                        instrument.append_to(direction, reference)
                    else:
                        instrument[direction] = reference
        return parameter

    def _link_action_value_to_parameter(
        self,
        action_id: str,
        direction: str,
        index: int,
        file_ref_id: str,
        parameter_id: str,
        file_id_map: dict[str, str],
        file_nodes_by_id: dict[str, dict[str, Any]],
    ) -> dict[str, str]:
        """Link the action-side value node to its formal parameter.

        Args:
            action_id: Crate action identifier that owns the value.
            direction: Parameter direction such as ``input`` or ``output``.
            index: One-based position within the direction-specific value list.
            file_ref_id: Provenance identifier of the referenced value.
            parameter_id: Crate identifier of the formal parameter.
            file_id_map: Mapping from provenance file IDs to crate file IDs.
            file_nodes_by_id: File-node lookup keyed by provenance ``@id``.

        Returns:
            A JSON-LD reference to the action-side value node.
        """
        if file_ref_id in file_id_map or file_ref_id in file_nodes_by_id:
            file_entity_id = file_id_map.get(file_ref_id, crate_safe_id(file_ref_id))
            file_entity = self.crate.get(file_entity_id)
            if file_entity:
                existing = {
                    reference_id(ref)
                    for ref in as_list(file_entity.properties().get("exampleOfWork"))
                }
                if parameter_id not in existing:
                    file_entity.append_to("exampleOfWork", {"@id": parameter_id})
            return {"@id": file_entity_id}

        value_id = self._property_value_id(
            action_id=action_id,
            direction=direction,
            index=index,
        )
        self.crate.add(
            ContextEntity(
                self.crate,
                value_id,
                properties={
                    "@type": "PropertyValue",
                    "name": str(file_ref_id),
                    "value": file_ref_id,
                    "exampleOfWork": {"@id": parameter_id},
                },
            )
        )
        return {"@id": value_id}

    def _property_value_id(self, action_id: str, direction: str, index: int) -> str:
        """Return a stable ID for a non-file action parameter value."""
        action_slug = action_id.removeprefix("#")
        return f"#{action_slug}-{direction}-{index}-value"

    def _add_action(
        self,
        action_node: dict[str, Any],
        action_id: str,
        input_parameters: list[dict[str, str]],
        output_parameters: list[dict[str, str]],
        action_tool_ids: dict[str, list[str]],
        fallback_tool_id: str,
        workflow_id: str | None,
    ) -> ContextEntity:
        """Add a ``CreateAction`` entity for an action node.

        Args:
            action_node: Provenance action node.
            action_id: Target crate identifier for the action.
            input_parameters: File or PropertyValue references representing
                action inputs.
            output_parameters: File or PropertyValue references representing
                action outputs.
            action_tool_ids: Mapping from action IDs to their execution tools.
            fallback_tool_id: Crate ID of the fallback software entity.
            workflow_id: Crate ID of the main workflow entity, when present.

        Returns:
            The contextual entity added to the crate.
        """
        properties: dict[str, Any] = {
            "@type": "CreateAction",
            "name": action_node.get("label", action_id),
            "instrument": self._instrument_id_for_action(
                action_id=action_id,
                action_tool_ids=action_tool_ids,
                fallback_tool_id=fallback_tool_id,
                workflow_id=workflow_id,
            ),
        }
        if action_node.get("description"):
            properties["description"] = action_node["description"]
        elif action_id == "#action_workflow_run":
            properties["description"] = self.settings.run_description
        if action_node.get("start time"):
            properties["startTime"] = action_node["start time"]
        if action_node.get("end time"):
            properties["endTime"] = action_node["end time"]
        if input_parameters:
            properties["object"] = (
                input_parameters[0] if len(input_parameters) == 1 else input_parameters
            )
        if output_parameters:
            properties["result"] = output_parameters
        return self.crate.add(
            ContextEntity(
                self.crate,
                action_id,
                properties=properties,
            )
        )

    def _instrument_id_for_action(
        self,
        action_id: str,
        action_tool_ids: dict[str, list[str]],
        fallback_tool_id: str,
        workflow_id: str | None,
    ) -> dict[str, str] | list[dict[str, str]]:
        """Resolve the workflow or software instrument for an action."""
        if action_id == "#action_workflow_run":
            return {"@id": workflow_id or fallback_tool_id}
        instruments = action_tool_ids.get(action_id, [fallback_tool_id])
        refs = [{"@id": tool_id} for tool_id in instruments]
        return refs[0] if len(refs) == 1 else refs

    def _add_workflow(
        self,
        fallback_tool_id: str,
        step_ids: list[str] | None = None,
        rule_tool_ids: dict[str, list[str]] | None = None,
        config_files: list[str] | None = None,
    ) -> str | None:
        """Add the Snakefile as the main workflow entity when available.

        Args:
            fallback_tool_id: Crate ID of the fallback software entity to use
                when no main tool was discovered.
            step_ids: Crate IDs of the workflow's ``HowToStep`` entities.

        Returns:
            The workflow entity ID, or ``None`` when no Snakefile is available.
        """
        workflow_path = main_snakefile_path(self.dag.workflow)
        if workflow_path is None:
            return None

        tools = list(
            dict.fromkeys(
                tool_id for rule_tools in (rule_tool_ids or {}).values() for tool_id in rule_tools
            )
        )
        if not tools:
            tools = [self.main_tool_id or fallback_tool_id]
        properties: dict[str, Any] = {
            "@type": [
                "File",
                "SoftwareSourceCode",
                "ComputationalWorkflow",
                "HowTo",
            ],
            "hasPart": [{"@id": tool_id} for tool_id in tools],
            "name": workflow_path.name,
            "encodingFormat": "text/plain",
            "contentSize": str(workflow_path.stat().st_size),
            "description": "Main Snakemake workflow definition",
            "conformsTo": {
                "@id": "https://bioschemas.org/profiles/ComputationalWorkflow/1.0-RELEASE"
            },
        }
        properties["version"] = (
            self.settings.workflow_version.strip() or _content_version(workflow_path)
        )
        if step_ids:
            properties["step"] = [{"@id": step_id} for step_id in step_ids]
        if config_files:
            references = [{"@id": path} for path in config_files]
            properties["buildInstructions"] = references[0] if len(references) == 1 else references
            for path in config_files:
                if Path(path).suffix.lower() not in {".yaml", ".yml"}:
                    continue
                config_entity = self.crate.get(path)
                if config_entity is not None:
                    config_entity["conformsTo"] = {
                        "@id": "https://conda.io/projects/conda/en/latest/user-guide/tasks/manage-environments.html#create-env-file-manually"
                    }
        workflow = self.crate.add_workflow(
            source=workflow_path,
            dest_path=(
                os.path.relpath(workflow_path.resolve(), Path.cwd())
                if getattr(self.settings, "metadata_only", False)
                else workflow_resource_destination(self.dag.workflow, workflow_path)
                or workflow_path.name
            ),
            lang="snakemake",
            main=False,
            fetch_remote=False,
            properties=properties,
            gen_cwl=False,
        )
        self.crate.mainEntity = {"@id": workflow.id}
        workflow["url"] = {"@id": workflow.id}
        language = self.crate.get(reference_id(workflow.properties()["programmingLanguage"]))
        language["softwareVersion"] = version("snakemake")
        language["version"] = version("snakemake")
        language["url"] = {"@id": SNAKEMAKE_URL}
        if any(
            reference_id(entity.properties().get("programmingLanguage"))
            == "https://www.python.org/"
            for entity in self.crate.get_entities()
        ):
            self.crate.add(
                ContextEntity(
                    self.crate,
                    "https://www.python.org/",
                    properties={
                        "@type": "ComputerLanguage",
                        "name": "Python",
                        "url": "https://www.python.org/",
                        "version": platform.python_version(),
                    },
                )
            )
        citation_id = "https://doi.org/10.1093/bioinformatics/bts480"
        if self.crate.get(citation_id) is None:
            self.crate.add(
                ContextEntity(
                    self.crate,
                    citation_id,
                    properties={
                        "@type": "ScholarlyArticle",
                        "name": "Snakemake: a scalable bioinformatics workflow engine",
                    },
                )
            )
        return workflow.id

    def _add_profile_creative_works(self) -> None:
        """Add profile descriptors referenced by ``conformsTo`` statements.

        Returns:
            None. CreativeWork entities are added to the crate in place.
        """
        for identifier, name in (
            (
                "https://bioschemas.org/profiles/ComputationalWorkflow/1.0-RELEASE",
                "Bioschemas ComputationalWorkflow profile 1.0",
            ),
            (
                "https://conda.io/projects/conda/en/latest/user-guide/tasks/manage-environments.html#create-env-file-manually",
                "Conda environment file instructions",
            ),
        ):
            if not any(
                identifier in {
                    reference_id(ref) for ref in as_list(entity.properties().get("conformsTo"))
                }
                for entity in self.crate.get_entities()
            ):
                continue
            self.crate.add(
                ContextEntity(
                    self.crate,
                    identifier,
                    properties={"@type": "CreativeWork", "name": name},
                )
            )
        self.crate.add(
            ContextEntity(
                self.crate,
                "https://w3id.org/ro/wfrun/process/0.6",
                properties={
                    "@type": ["CreativeWork", "Profile"],
                    "name": "Process Run Crate",
                    "version": "0.6",
                },
            )
        )
        self.crate.add(
            ContextEntity(
                self.crate,
                "https://w3id.org/ro/wfrun/workflow/0.6",
                properties={
                    "@type": ["CreativeWork", "Profile"],
                    "name": "Workflow Run Crate",
                    "version": "0.6",
                },
            )
        )
        self.crate.add(
            ContextEntity(
                self.crate,
                "https://w3id.org/ro/wfrun/provenance/0.6",
                properties={
                    "@type": ["CreativeWork", "Profile"],
                    "name": "Provenance Run Crate",
                    "version": "0.6",
                },
            )
        )
        self.crate.add(
            ContextEntity(
                self.crate,
                "https://w3id.org/workflowhub/workflow-ro-crate/1.1",
                properties={
                    "@type": ["CreativeWork", "Profile"],
                    "name": "Workflow RO-Crate",
                    "version": "1.1",
                },
            )
        )
