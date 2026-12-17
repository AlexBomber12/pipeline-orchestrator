# Pipeline Orchestrator

> **April 10 – December 17, 2026 · Active development has ended.**
> We’re keeping this repository as a record of what it took to leave an AI coding agent working on its own in 2026.

## Why we built it

We wanted our evenings back.

In April, an agent could already write a patch and open a pull request. Then the tests would finish while we were away from the keyboard. A reviewer might spot a problem. The agent could often fix it, but someone still had to bring it the feedback, check the next run, merge the change and start the next task. That someone was us.

Pipeline Orchestrator took over those handoffs. We could leave a queue of small tasks in Git, each with its dependencies and acceptance criteria. The daemon picked up the next one, ran the agent, watched GitHub for test results and reviews, and sent failures back for another attempt. When the checks and review passed, it could merge the PR and move on.

## What happened along the way

We [started on April 10](https://github.com/AlexBomber12/pipeline-orchestrator/commit/e787c8e5854305873193ef3b5b138e4fb9603219) with [Claude Code](https://github.com/AlexBomber12/pipeline-orchestrator/pull/7). A week later we added [Codex CLI](https://github.com/AlexBomber12/pipeline-orchestrator/pull/76). By May the daemon was managing several repositories, and other tools could [validate tasks through MCP](https://github.com/AlexBomber12/pipeline-orchestrator/pull/327) before adding them to the queue.

We used Orchestrator to develop Orchestrator itself. One October change captures what made that hard. [PR #631](https://github.com/AlexBomber12/pipeline-orchestrator/pull/631) was about preserving work when an agent opened a PR and then failed. While working on that very change, the pipeline reached its limit of 25 fix attempts and [marked the task as failed](https://github.com/AlexBomber12/pipeline-orchestrator/commit/7a6cd10e1e071a22ed1b06f57f7c9c968088cb88). The PR [merged later that day](https://github.com/AlexBomber12/pipeline-orchestrator/commit/6805432dc424e739078bc8be5603aa1a72d16f64). Both records are still here.

After a restart, how could we tell what had already happened and what was safe to try again? That question shaped our work on [recovery](https://github.com/AlexBomber12/pipeline-orchestrator/pull/673) and [evidence of completion](https://github.com/AlexBomber12/pipeline-orchestrator/pull/680). In November we brought activity from all repositories into [one timeline](https://github.com/AlexBomber12/pipeline-orchestrator/pull/726) so we could see what had happened while we were away.

## Why we stopped

By December we were still shipping changes, but we had stopped reaching for Orchestrator. In our day-to-day work, Codex could now stay with a task across several pull requests, investigate unexpected failures and adjust its plan. Much of the coordination we had spent the spring building had become part of a single session.

We still had decisions to make. Was this the right problem to solve? Did the result work for the person who needed it? Was it time to stop? We asked that last question about Orchestrator, too.

On December 17 we decided to leave the project here. Eight months earlier, keeping an agent going after the first pull request had been a project in its own right. We wanted to remember that.

<details>
<summary>История проекта на русском языке</summary>

### Зачем мы это сделали

Мы хотели вернуть себе вечера.

В апреле 2026 года агент уже мог написать код и открыть pull request. Но стоило отойти от компьютера, как заканчивались тесты или приходили замечания. Агент часто мог сам всё исправить. Оставалось передать ему замечания, дождаться новой проверки, принять изменение и дать следующую задачу. И так весь вечер.

Мы оставили в Git очередь небольших задач с зависимостями и критериями приёмки. Orchestrator выбирал следующую задачу, запускал агента, следил за проверками и передавал ему замечания. После успешных проверок и одобрения он мог сам выполнить слияние и продолжить работу.

### Как развивался проект

Начали 10 апреля с Claude Code. Через неделю подключили Codex CLI. В мае Orchestrator уже работал с несколькими репозиториями, а через MCP можно было проверить задание до его постановки в очередь.

С помощью Orchestrator мы разрабатывали и сам Orchestrator. В октябре в [PR #631](https://github.com/AlexBomber12/pipeline-orchestrator/pull/631) мы решали, как сохранить работу, если агент успел открыть PR, а затем завершился с ошибкой. На этой самой задаче после 25 попыток исправления Orchestrator остановился и записал в [файл задачи](tasks/PR-402.md) статус `ERROR`. Позже в тот же день изменения вошли в основную ветку. В истории остались обе записи.

Как после перезапуска понять, что уже сделано и что можно безопасно повторить? Этому мы посвятили значительную часть осени. В ноябре собрали события всех репозиториев в одну ленту, чтобы по возвращении можно было увидеть, что произошло за время нашего отсутствия.

### Почему мы остановились

К декабрю мы заметили, что почти перестали запускать Orchestrator. За одну длинную сессию Codex уже мог провести задачу через несколько PR, разобраться с неожиданной проблемой и скорректировать план. Многое из того, что мы программировали весной, агент теперь делал сам.

За нами оставались другие вопросы. Ту ли проблему мы решаем? Помогло ли это человеку, для которого мы всё затеяли? Пора ли остановиться? Последний вопрос мы задали и про сам Orchestrator.

17 декабря мы решили закончить активную разработку и сохранить проект. Всего восемь месяцев назад, чтобы агент продолжил работу после первого PR, нам пришлось написать для этого отдельную программу. Хочется помнить, что было и такое время.

</details>

## Technical reference

The original operating notes follow. They describe the project as it stood in 2026. See also the [design notes](DESIGN.md) and [project roadmap](docs/roadmap.md).

The daemon runs Claude Code or Codex CLI. The [repository instructions](AGENTS.md) describe the `AUTO PR`, `PLANNED PR` and `FIX FEEDBACK` workflows.

## Architecture

Three components share a single `/data` runtime root:

- **daemon** — stateless pipeline state machine. Reads structured headers from
  `tasks/PR-*.md` files, derives statuses from git state via `task_status.py`,
  and queries the GitHub API on every tick to decide what to do next.
  Recoverable from a cold restart because runtime state is rebuilt from
  `tasks/QUEUE.md` and GitHub rather than process memory.
- **web** — FastAPI dashboard (Jinja2 + HTMX). Renders the current state of
  repositories and PRs. Provides settings UI for managing repos and daemon
  configuration, and supports uploading task files and pushing them to repos.
- **redis** — bridge that lets the dashboard observe daemon state without
  reaching into its internals.

Sources of truth:

- `tasks/PR-*.md` files for what work to do (one file per PR, with structured
  headers). `tasks/QUEUE.md` is a derived artifact that the daemon
  auto-generates during eligible IDLE cycles for human readability, and it
  remains a daemon recovery input on startup today.
- GitHub (via `gh` CLI) for PR status, reviews, and Codex reactions.
- `config.yml` for which repositories the daemon manages.

## Quick Start

```sh
docker compose up --build
```

On first run, log in to the tools that the daemon shells out to:

```sh
docker compose exec daemon gh auth login
docker compose exec daemon claude login
docker compose exec daemon codex login
```

Authenticate either Claude Code (`claude login`) or Codex CLI (`codex login`) depending on which coder a repo is configured to use; both can be authenticated to support fallback. The daemon's auth probe is implemented in `src/coders/codex.py::check_auth` and runs `codex login status` to verify the Codex session.

The dashboard is then available at http://localhost:8000.

Each connected repository must have a `CLAUDE.md` file that includes
`Read and follow AGENTS.md in this repository.` so the Claude Code agent
picks up the pipeline's conventions.

## Configuration

`config.yml` lives at the project root and is mounted into both the
`web` and `daemon` containers. Minimal example with one repository:

```yaml
repositories:
  - url: https://github.com/my-org/my-repo.git
    branch: main
    auto_merge: true

coder_plugins:
  claude: src.coders.claude:ClaudePlugin
  codex: src.coders.codex:CodexPlugin

daemon:
  poll_interval_sec: 60
  review_timeout_min: 20
  hung_fallback_codex_review: true
  error_handler_use_ai: true
  coder_settings:
    claude:
      model: opus
    codex:
      reasoning_effort: high
  fix_idle_timeout_sec: 1800
  fix_iteration_cap: 15
  planned_pr_timeout_sec: 3600

web:
  host: 0.0.0.0
  port: 8000

auth:
  claude_config_dir: /data/auth/claude
  gh_config_dir: /data/auth/gh
```

`PO_FIX_ITERATION_CAP` overrides `daemon.fix_iteration_cap` for daemon runs.

Coder model choices are stored by stable plugin ID under
`daemon.coder_settings`. Legacy `daemon.claude_model` and
`daemon.codex_model` values remain supported as fallbacks when a plugin does
not have an explicit generic `model` setting. An explicit generic value wins
over its legacy fallback. Codex preserves `model: ""` as the CLI-default
choice; Claude normalizes an empty choice to its `opus` default.

`coder_plugins` is a top-level mapping from a stable, route-safe plugin ID
(ASCII letters/digits, underscores, and hyphens) to a trusted `module:factory`
reference. The IDs `gh` and `any` are reserved for infrastructure status and
task-level inheritance respectively. The no-argument factory must be importable
in both the web and daemon Python environments and must return a complete
`CoderPlugin` whose `name` exactly matches the configured ID. Claude and Codex
use the references shown above as compatibility defaults. An explicit entry
with either ID replaces that default; any other ID adds a registry entry.
Plugin options remain separate under `daemon.coder_settings.<plugin-id>`.
Those persisted option values are strings, which keeps configured model keys
safe across both startup and config-file reload validation without importing
plugin modules during configuration parsing. A plugin model binding cannot use
`reasoning_effort` as its `setting_key`; that key is reserved for the plugin's
execution option.

Plugin modules are operator-managed code: loading a reference does not install
packages, download code, or sandbox the import. Definitions are loaded only at
service startup, so deploy the module and restart both `web` and `daemon` after
changing `coder_plugins`; config reload does not hot-swap implementations.
Registration exposes shared metadata and generic model controls. Runtime
dispatch is authorized by the registry that the daemon loaded successfully at
startup. A loaded plugin ID can be selected as the global default with
`daemon.coder`, as a repository override with `repositories[].coder`, or as a
hard task pin with the task header `Coder: <plugin-id>`. `Coder: any` retains
the inherited candidate and fallback behavior instead of hard-pinning a
provider. Registered plugins participate in the same priority, exploration,
disable, authentication, and rate-limit admission rules as the built-ins.
Unknown, unloaded, or unavailable hard pins are rejected rather than falling
back to another coder. The dashboard offers every successfully loaded registry
plugin as an editable global default and repository override, labels choices
with plugin display names, and persists their stable IDs. A saved selection
that is no longer available remains visible as unavailable and read-only until
the operator chooses another loaded plugin or restores repository-level
automatic selection. Legacy model-field
fallbacks are likewise owned by their built-ins (`claude_model` by `claude`
and `codex_model` by `codex`); additional plugins must set their model
metadata's `config_field` to `None` and use `coder_settings`. Configured model
catalog methods run through the daemon in bounded worker processes, while the
web cache key is derived from validated configuration; configured catalog code
does not execute inside the web control plane. The daemon also supplies
validated plugin metadata to web over Redis, so configured modules and
factories are never imported or instantiated by FastAPI. If daemon metadata is
temporarily unavailable, the dashboard still starts with that plugin marked
unavailable and its model-setting control disabled, then retries the daemon
metadata until the control can recover without a web restart. Configured
authentication checks also cross the daemon bridge and remain bounded by its
worker deadline; independent metadata, authentication, and catalog requests
run concurrently under a fixed daemon-side limit.

Codex reasoning effort can be overridden for each new invocation with
`daemon.coder_settings.codex.reasoning_effort`. Omit the key or set it to an
empty string to let the Codex CLI use its configured/default effort. A nonempty
value is forwarded unchanged; supported values depend on the selected model.

## Local development

For one-time setup of GitHub Actions integration tests (GitHub App provisioning), see [docs/ci-setup.md](docs/ci-setup.md).

For local debugging of e2e tests (running tests against a local test stack outside of CI), see [docs/local-e2e.md](docs/local-e2e.md).

The `@anthropic-ai/claude-code` and `@openai/codex` CLI versions are pinned in `Dockerfile` via build args. See [docs/runbooks/upgrade-cli-versions.md](docs/runbooks/upgrade-cli-versions.md) to upgrade.
