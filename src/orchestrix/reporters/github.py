"""GitHub commit status, and an optional pull-request comment.

* **Commit status** (``POST /repos/{repo}/statuses/{sha}``): ``pending`` when a run starts,
  then ``success`` or ``failure``, under the context ``orchestrix/<suite>``. Branch protection
  can require it, which turns a suite into a merge gate.
* **PR comment**: the Markdown summary, posted once per suite and edited in place on later
  runs (found by a hidden marker), so a PR doesn't fill up with bot comments.

Needs a token allowed to write statuses (and, for comments, pull requests / issues). In
GitHub Actions, :meth:`GitHubReporter.from_env` picks everything up from the standard
variables (``GITHUB_TOKEN``, ``GITHUB_REPOSITORY``, ``GITHUB_SHA``, ``GITHUB_REF``).
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Mapping
from typing import Any, Literal

import httpx

from orchestrix.controller.schemas import RunView
from orchestrix.events import EventBus, RunCompleted, RunStarted
from orchestrix.reporters import markdown
from orchestrix.reporters.base import Reporter, ReporterError, summary_line

StatusState = Literal["pending", "success", "failure", "error"]
_SHA = re.compile(r"^[0-9a-f]{40}$")
_PR_REF = re.compile(r"^refs/pull/(\d+)/")
DESCRIPTION_CHARS = 140  # GitHub's limit for a status description


class GitHubReporter(Reporter):
    name = "github"

    def __init__(
        self,
        token: str,
        repo: str,
        *,
        sha: str | None = None,
        pr: int | None = None,
        target_url: str | None = None,
        context_prefix: str = "orchestrix",
        api_url: str = "https://api.github.com",
        client: httpx.Client | None = None,
    ) -> None:
        if not token:
            raise ReporterError("GitHub reporter needs a token (GITHUB_TOKEN or ORX_GITHUB_TOKEN)")
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo or ""):
            raise ReporterError(f"GitHub repository must look like owner/name, got {repo!r}")
        self.repo = repo
        self.sha = sha
        self.pr = pr
        self.target_url = target_url
        self.context_prefix = context_prefix
        self._client = client or httpx.Client(timeout=15.0)
        self._owns_client = client is None
        self._client.base_url = httpx.URL(api_url.rstrip("/") + "/")
        self._client.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "orchestrix",
            }
        )

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        client: httpx.Client | None = None,
        **overrides: Any,
    ) -> GitHubReporter:
        """Configure from GitHub Actions / ``ORX_GITHUB_*`` variables (``ORX_`` ones win)."""
        env = os.environ if env is None else env

        def pick(*names: str) -> str | None:
            return next((env[n] for n in names if env.get(n)), None)

        pr = pick("ORX_GITHUB_PR")
        if pr is None and (m := _PR_REF.match(env.get("GITHUB_REF", ""))):
            pr = m.group(1)
        target_url = pick("ORX_GITHUB_TARGET_URL", "BUILD_URL")
        if target_url is None and (run_id := env.get("GITHUB_RUN_ID")):
            server = env.get("GITHUB_SERVER_URL", "https://github.com")
            target_url = f"{server}/{env.get('GITHUB_REPOSITORY', '')}/actions/runs/{run_id}"
        settings: dict[str, Any] = {
            "token": pick("ORX_GITHUB_TOKEN", "GITHUB_TOKEN") or "",
            "repo": pick("ORX_GITHUB_REPO", "GITHUB_REPOSITORY") or "",
            "sha": pick("ORX_GITHUB_SHA", "GITHUB_SHA"),
            "pr": int(pr) if pr and pr.isdigit() else None,
            "target_url": target_url,
            "api_url": pick("ORX_GITHUB_API_URL", "GITHUB_API_URL") or "https://api.github.com",
        }
        settings.update({k: v for k, v in overrides.items() if v is not None})
        return cls(client=client, **settings)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    # -- reporting ------------------------------------------------------------------------------

    def attach(self, bus: EventBus) -> Callable[[], None]:
        """Pending status when a run starts; final status (and comment) when it completes."""
        off_started = bus.subscribe(RunStarted, self.started)
        off_completed = bus.subscribe(RunCompleted, lambda e: self.report(e.run))

        def detach() -> None:
            off_started()
            off_completed()

        return detach

    def started(self, event: RunStarted) -> None:
        sha = self._sha(event.commit)
        if sha:
            self.set_status(
                sha,
                "pending",
                f"Running {event.total} task(s)…",
                context=event.suite_name,
                run_id=event.run_id,
            )

    def report(self, run: RunView) -> str:
        done = []
        if sha := self._sha(run.commit):
            pending = run.status.total - run.status.done
            state: StatusState = "success" if run.ok and not pending else "failure"
            if run.status.state == "cancelled":
                state = "error"
            self.set_status(
                sha, state, summary_line(run), context=run.suite_name, run_id=run.run_id
            )
            done.append(f"status {state} on {sha[:12]}")
        if self.pr is not None:
            url = self.comment(run)
            done.append(f"comment {url}")
        if not done:
            raise ReporterError(
                "nothing to report to GitHub: no full commit SHA (pass --commit or set "
                "GITHUB_SHA) and no pull request (ORX_GITHUB_PR)"
            )
        return f"GitHub {self.repo}: " + ", ".join(done)

    def set_status(
        self, sha: str, state: StatusState, description: str, *, context: str, run_id: str = ""
    ) -> None:
        """Set the ``<prefix>/<context>`` status of ``sha``. A ``{run_id}`` in ``target_url``
        is replaced by ``run_id``."""
        body: dict[str, Any] = {
            "state": state,
            "description": description[:DESCRIPTION_CHARS],
            "context": f"{self.context_prefix}/{context}",
        }
        if self.target_url:
            body["target_url"] = self.target_url.replace("{run_id}", run_id)
        self._call("POST", f"repos/{self.repo}/statuses/{sha}", json=body)

    def comment(self, run: RunView) -> str:
        """Create or update this suite's summary comment on the PR. Returns its URL."""
        marker = f"<!-- orchestrix:{run.suite_name} -->"
        link = self.target_url.replace("{run_id}", run.run_id) if self.target_url else None
        body = marker + "\n" + markdown.render(run, link=link)
        existing = self._find_comment(marker)
        if existing is None:
            data = self._call(
                "POST", f"repos/{self.repo}/issues/{self.pr}/comments", json={"body": body}
            )
        else:
            data = self._call(
                "PATCH", f"repos/{self.repo}/issues/comments/{existing}", json={"body": body}
            )
        return str(data.get("html_url", ""))

    def _find_comment(self, marker: str) -> int | None:
        url: str | None = f"repos/{self.repo}/issues/{self.pr}/comments?per_page=100"
        while url:
            response = self._send("GET", url)
            for c in response.json():
                if marker in (c.get("body") or ""):
                    return int(c["id"])
            url = response.links.get("next", {}).get("url")
        return None

    # -- plumbing -------------------------------------------------------------------------------

    def _sha(self, commit: str | None) -> str | None:
        for candidate in (commit, self.sha):
            if candidate and _SHA.match(candidate.lower()):
                return candidate.lower()
        return None

    def _call(self, method: str, url: str, **kwargs: Any) -> dict[str, Any]:
        data = self._send(method, url, **kwargs).json()
        return data if isinstance(data, dict) else {}

    def _send(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        try:
            response = self._client.request(method, url, **kwargs)
        except httpx.HTTPError as exc:
            raise ReporterError(f"GitHub API unreachable: {exc}") from exc
        if response.is_error:
            try:
                message = response.json().get("message", response.text)
            except ValueError:
                message = response.text
            raise ReporterError(
                f"GitHub API {method} {response.request.url.path}: {response.status_code} {message}"
            )
        return response
