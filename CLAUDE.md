# Claude Code instructions

## Work with pstack

`.claude/settings.json` installs the [pstack](https://github.com/cursor/plugins/tree/main/pstack) plugin (`pstack@cursor-plugins`) in every Claude Code session on this repository.

- For any change beyond a small, obvious edit, such as a new workload, a storage backend, a fix, or a measured result, work in poteto-mode. Read the plugin's `docs/harness/claude-code.md` (it maps pstack's Cursor names to Claude Code), then read `skills/poteto-mode/SKILL.md` and follow it. The `Skill` tool refuses this skill, so read the file. The plugin's folder is `~/.claude/plugins/cache/cursor-plugins/pstack/<version>/`; use the highest version.
- Any number you report from a run goes through pstack's `benchmark-checklist` skill.
- If the plugin is not installed in the session, say so in one line and carry on without it.
