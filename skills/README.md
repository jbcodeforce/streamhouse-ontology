# Agent skills

Skills that let an agent use the ontology. Each folder is a standard skill (`SKILL.md` with frontmatter), so Claude Code and other agents that read the same layout can load it.

| Skill | Purpose |
|---|---|
| [flink-sql-with-ontology](flink-sql-with-ontology/SKILL.md) | Answer a business question with one Flink SQL query: look up tables, columns, joins and cluster table names in the ontology, then validate |

## Tools the skills call

The skills drive `streamhouse-tools` (`concepts`, `describe`, `join-path`, `ddl`, `search`, `validate`), a command installed by this project (`src/streamhouse_ontology/cli/tools.py`). It reads the ontology database from `$ONTOLOGY_DB_URL`.

Put it on the PATH once, from the repository root:

```bash
uv tool install --editable .
streamhouse-tools concepts     # check it works
```

## Link a skill into an agent

Symlink, so a `git pull` updates the skill.

Claude Code, for all projects:

```bash
ln -s "$PWD/skills/flink-sql-with-ontology" ~/.claude/skills/flink-sql-with-ontology
```

Claude Code, one project only (run from that project):

```bash
mkdir -p .claude/skills
ln -s /path/to/streamhouse-ontology/skills/flink-sql-with-ontology .claude/skills/flink-sql-with-ontology
```

Set `ONTOLOGY_DB_URL` in the environment the agent runs in, and allow the tool without a prompt if you want, with `Bash(streamhouse-tools:*)` in the permissions.
