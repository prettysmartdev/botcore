# Subagents for local development

## Subagent 1:
- name: durability-reviewer
- description: reviews changes to the store, queue and turn engine against the rules in `architecture/design.md`: the epoch check in every runner write, one writer per log, feed order, lock order, and nothing kept only in a cache
Settings:
- model: inherit
- tools: read and search
- permissions: read-only

## Subagent 2:
- name: sdk-parity
- description: checks that an SDK change exists in every language, behaves the same, and is covered by the conformance suite
Settings:
- model: inherit
- tools: read, search, and running tests
- permissions: no edits outside `conformance/`
