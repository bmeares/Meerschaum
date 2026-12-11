# 0015. Team terminals request plugin installs in-band; the server unpacks them

Status: accepted (5.2.4), amended (5.2.6: deletes, publishes). Sources: `crates/meerschaum-core/src/terminal_request.rs`,
`crates/meerschaum-core/src/plugin_unpack.rs`, `crates/meerschaum-server/src/webterm/plugin_requests.rs`,
`crates/meerschaum-cli/src/native/terminal_requests.rs`, `crates/meerschaum-cli/src/native/lifecycle.rs`
(unpack installs), `crates/meerschaum-server/src/routes/execute/plugin_runs.rs` (the console's runs, 5.2.6),
`crates/meerschaum-server/src/routes/plugins.rs` (`delete_as`, `publish_as`, 5.2.6),
`crates/meerschaum-server/src/webterm/plugin_package.rs` (terminal publishes, 5.2.6),
[Teams on One Instance](../zensical/reference/api-instance/teams.md) ("From a team terminal").

## Context

A member of an isolated team works in their team terminal, but its configuration holds only the
team's connectors, its environment carries no credentials and its sandbox denies Unix sockets
([ADR 0009](0009-team-execution-requires-enforced-sandbox.md)), so `install plugins X` there has no
repository to reach. The console's Plugins page did not fill the gap either: its install job ran in
the member's primary team, so an isolated member's job was team-scoped. That job had no
`api:this_server` connector, because `MRSM_API_*` variables never reach team processes, and its
sandbox may not write the server's plugins directory. Running the same job outside the sandbox
would run the team's code (`setup()`, package builds) with the server's authority.

## Decision

1. **Unpack installs.** A repository plugin is installed for a member of an isolated team by a job
   outside the team's scope that runs none of the plugin's code. It is the console's run (`execute-*`,
   `mrsm_execution.origin: console_plugins`) owned by the member, with no `team`, so it is private to
   them and administrators. It runs `install plugins <name> -r api:this_server`. `api:this_server`
   holds a five-minute bearer of the member limited to `plugins:read`, so the download is only what
   the member may read. `MRSM_PLUGIN_UNPACK=<name>` restricts the action to unpacking into
   `<root>/team_plugins` (excluded from unsandboxed host plugin discovery and `.internal/plugins`,
   linked only into authorized isolated teams' sandboxes): the archive's
   members are checked (no traversal, absolute paths or links, and size and entry caps), no virtual
   environment, packages or `setup()`, and native plugins (which need a build) are refused.
   Requirements install later inside the team sandbox (`install required`, `setup plugins`).
2. **Terminal requests.** The `mrsm` CLI in a team terminal writes one request into its own output:
   `OSC 7701 ; mrsm.install ; <name>` (wrapped in tmux's passthrough under tmux). The terminal bridge
   strips it from what the browser sees and acts for the member of the websocket session. The
   request carries a plugin name and nothing else: no user, flags or repository. The bridge
   recognizes only a complete, printable request under 160 bytes outside other escape strings; a
   request split across writes is reassembled, anything else passes through untouched.
3. **Same rights as the console.** The bridge reads the member's access fresh and applies the
   console's install rule against the terminal's own team: plugin management (`plugins:read`, the
   terminal's team has `plugins_write`, and non-administrators may act: no `--secure`), the plugin
   granted to that team and present in this server's repository. An ungranted and an unknown name
   get the same answer (`may not exist ... or may not be granted to your team`). After a successful
   unpack the bridge revalidates the terminal's team authorization and marks that team's terminals
   for refresh (it never adds new team grants). Requests are limited per member (one at a time,
   five a minute).
4. **Replies are inert.** The bridge answers by writing `OSC 7701 ; mrsm.reply ; <status> ; <hex message>`
   into the terminal's input, as a terminal answers a query. A reply that arrives after the CLI
   stopped waiting is hex text in a prompt, never a command.

## Considered options

- **A credential or a socket inside the sandbox:** gives team code a channel to the main API; refused
  by ADR 0007 and 0009.
- **Running the console's full install outside the sandbox:** runs team code as the server.
- **An HTTP route or the executors' plugin delivery:** needs new credentials in the team process.

## Consequences

- Team code in the terminal can write the request too. That is accepted: it acts as the same member,
  with the same rights, through the same checks and limits as the console.
- The team tmux server allows passthrough (`allow-passthrough on`), so team programs can write escape
  sequences to the browser's terminal; plain-shell team terminals always could. It is set apart
  from the lockdown: a tmux older than 3.3 refuses it, the terminal still opens, and the CLI says
  to install from the console instead when no reply comes.
- The plugin is usable in the next team terminal only: the sandbox's rules and the team's plugin
  links are fixed when the shell starts. The member is told to type `exit` and reopen the terminal.
- A process that unpacks into the plugins directory without `MRSM_PLUGIN_UNPACK` is a full install:
  only the server and the console create these jobs, and they always set it.

## Amendment (5.2.6): plugin deletes

1. **A verb per action.** A request is `OSC 7701 ; mrsm.<verb> ; <name>`, still a plugin name and
   nothing else. The verbs are `install` and `delete` (`terminal_request::Verb`); an unknown verb is
   another program's escape string and passes through untouched. `delete plugins <name>` in a team
   terminal (no repository, or this server's) asks for `delete`, after the CLI's usual
   confirmation.
2. **The API's rules and answers.** The bridge deletes as a full login of the session's member,
   read fresh, through the same code as `DELETE /plugins/{name}`: the member owns the plugin and
   holds `plugins:delete` where the route requires it (an isolated member gets it from a team with
   `plugins_write`), and one of their teams may write plugins. A refusal is the route's answer word
   for word (`Plugin '<name>' is not registered.`, `User '<member>' cannot delete plugin '<name>'.`),
   so the terminal reveals nothing the API does not. As through the API, the plugin's archive is
   removed and its grants on the member's writing teams are released; unpacked copies in
   `team_plugins` stay until uninstalled.
3. **Same limits and refresh.** A delete counts against the member's install limits (one request
   at a time, five a minute, across every verb). When it released a grant, the bridge marks the
   terminal's and those teams' terminals for refresh and tells the member to reopen.
4. **No reply channel.** When no reply comes (a tmux older than 3.3), the CLI says to delete from the
   console's Plugins page or from a local CLI (`delete plugins <name> -r api:<label>`).

Restricted terminals (teams that do not run code) never reach the bridge: their lines go through
the execute policy, which refuses `delete plugins` to non-administrators.

## Amendment (5.2.6): plugin publishes and the packaging boundary

1. **The `publish` verb.** `register plugins <name>` in a team terminal (no repository, or this
   server's) asks for `OSC 7701 ; mrsm.publish ; <name>`. The request still carries a plugin name
   and nothing else: the CLI uploads no archive, sends no version or description, and asks no
   description question. When no reply comes, it points to the console and to a local CLI
   (`register plugins <name> -r api:<label>`).
2. **The server packages the plugin.** Team code cannot write any plugins directory (ADR 0009), so
   what a member publishes from a terminal is a plugin their team's plugins directory links to and
   that lives in the team plugin store `<root>/team_plugins` (where the console's authoring and
   unpack installs put it). The bridge refuses a plugin not granted to the terminal's team, and one
   that one of the server's plugins directories holds (those take precedence in the team's links,
   and only an administrator publishes them). Packaging is the boundary between team-chosen files
   and the server's authority:
   - no links: the store, the plugin and every entry below it are opened relative to their
     directory with `O_NOFOLLOW`, and a symbolic link anywhere refuses the publish, so nothing
     outside the plugin's directory is read; names come from directory listings, never from the
     request;
   - only regular files and directories (a FIFO, socket or device refuses it);
   - directories nest at most 32 deep below the plugin (`MAX_DIRECTORY_DEPTH`), which also bounds
     the directory handles held open at once;
   - the unpack caps (`plugin_unpack::MAX_MEMBERS`, `MAX_MEMBER_BYTES`,
     `MAX_ARCHIVE_EXTRACTED_BYTES`), every listed entry counted, and the upload limit of
     `POST /plugins/{name}` on the compressed archive;
   - no builds: a native plugin (`<name>.rs`, or a directory with `plugin.toml` or `Cargo.toml`) is
     refused, as for unpack installs; no plugin code is imported or run, and the version is read
     from the source text (`__version__`).
   `__pycache__`, `*.pyc` / `*.pyo` and dotfiles are skipped, as `register plugins` skips them; a
   plugin's `.gitignore` is not applied.
   Because the bridge packages only from the store, and only plugins granted to the terminal's
   team, code a member writes in the terminal cannot be published from there: it reaches the
   store first through the console's authoring (create or upload, which also grant it to the
   writing team) or through an install of an already published version, and a terminal opened
   after that publishes it.
3. **The API's rules and answers.** The bridge publishes as a full login of the session's member,
   read fresh, through the same code as `POST /plugins/{name}` (`routes::plugins::publish_as`):
   `plugins:write` where the route requires it, a team that may write plugins, plugin registration
   allowed, and the name unowned or the member's. A refusal is the route's answer word for word
   (`User '<member>' cannot edit plugin '<name>'.`). As through the API, the plugin is recorded for
   the member's writing team, and a published description is kept.
4. **Same limits and refresh.** A publish counts against the member's limits shared by every verb.
   When it records the plugin for a team other than the terminal's, the bridge marks both teams'
   terminals for refresh and tells the member to reopen.

Restricted terminals refuse `register plugins` through the execute policy, as they refuse
`delete plugins`.

## Amendment (5.2.6): console plugin runs

The console's plugin actions (Install, Reinstall, Update, Uninstall) are started by the Main API
through `POST /execute/plugins/{name}` with a body of only `{"action": ...}`; the route builds the
command and the job. It starts every console plugin run, not only the unpack installs of isolated
members: a plugin manager outside an isolated team gets a full install (from this server, with a
`plugins:read` bearer of theirs, or from the recorded origin for Update) and an uninstall, run in
their primary team as `POST /execute` would run them. The reason is the same as for every other
console job: the Python API host never starts a job, because a team's job needs the native
host's pre-start confinement, which Python embedding cannot provide. `POST /execute` still
refuses non-administrators' `install` and `uninstall plugins`.
