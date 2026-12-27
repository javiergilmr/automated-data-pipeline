"""Decide whether the latest run needs a person, and say why."""

from __future__ import annotations


def alert_message(history: list[dict]) -> str:
    """Markdown describing the problems of the newest run, or "" when there is none."""
    if not history:
        return ""
    run = history[-1]
    problems = [f"- Quality check `{i['check']}` ({i['severity']}): {i['failed']} failures"
                for i in run.get("issues", [])]
    if run.get("wrong"):
        problems.append(f"- {run['wrong']} records differ from the source systems")
    if run.get("error"):
        problems.append(f"- The run stopped with `{run['error']}`")
    if run["status"] != "ok" and not problems:
        problems.append("- A rejected batch could not be recovered")
    if not problems:
        return ""
    headline = "failed" if run["status"] != "ok" else "finished with warnings"
    return "\n".join([f"The pipeline run of {run['at']} {headline}.", "",
                      f"Data delivered through: {run.get('through', 'not reached')}", "",
                      *problems]) + "\n"
