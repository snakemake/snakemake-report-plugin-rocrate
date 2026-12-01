"""Resolve the main Snakefile independently of Snakemake's output directory."""

from pathlib import Path
from typing import Any


def main_snakefile_path(workflow: Any) -> Path | None:
    """Return the source path supplied by Snakemake for the main Snakefile."""
    snakefile = workflow.main_snakefile
    if not snakefile:
        return None

    path = Path(snakefile)
    if path.is_absolute():
        return path

    # Snakemake can change cwd for --directory after locating the Snakefile.
    # Its run directory still points to the directory used to locate it.
    rundir = getattr(workflow, "rundir", None)
    if rundir is not None:
        candidate = Path(rundir) / path
        if candidate.is_file():
            return candidate.resolve()
    return path.resolve()


def workflow_resource_destination(workflow: Any, source_path: Path) -> str | None:
    """Preserve a source path within the working or workflow run directory."""
    source_path = source_path.resolve()
    roots = [Path.cwd()]
    if (rundir := getattr(workflow, "rundir", None)) is not None:
        roots.append(Path(rundir))
    for root in roots:
        try:
            return str(source_path.relative_to(root.resolve()))
        except ValueError:
            pass
    snakefile = main_snakefile_path(workflow)
    if snakefile is None:
        return None
    source_root = snakefile.resolve().parent
    try:
        return str(Path(source_root.name) / source_path.relative_to(source_root))
    except ValueError:
        return None
