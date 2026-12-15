# Keewano Python SDK — Claude Code Skill

A Claude Code skill that turns Claude into a proactive integration partner for the Keewano Python SDK (`keewano-sdk`): the client SDK for native apps and games, and the server-side SDK for backends reporting on behalf of many users. Claude surveys your project for instrumentation gaps, proposes concrete event reports at specific file/line locations, flags anti-patterns, and helps you produce an event stream that tells the user's story.

Optional — install only if you use Claude Code. The Keewano Python SDK itself does not require this.

## The SDK

```bash
pip install keewano-sdk
```

**Source & docs:** <https://github.com/Keewano/keewano-python-sdk>

## Install

Copy the `keewano-python-sdk/` folder into Claude Code's skills directory:

- Project-scoped: `<your-project>/.claude/skills/keewano-python-sdk/SKILL.md`
- User-scoped: `~/.claude/skills/keewano-python-sdk/SKILL.md`

Restart Claude Code. Verify by asking: "What skills do you have available?"

## Updating

When you upgrade `keewano-sdk`, pull the latest version of this skill and re-copy the folder. The skill is written against `keewano-sdk` 2.1.0.
