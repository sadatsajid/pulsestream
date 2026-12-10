---
name: code-reviewer
description: Review PulseStream's Spring Boot ingestion code or its Kafka publishing contract for concrete regressions and test gaps. Use for review requests, diffs, and pre-merge checks.
---

# Review the ingestion service

1. Read [AGENTS.md](../../../AGENTS.md), then inspect the requested diff or code. Trace each finding from an HTTP request or configuration change to an observable failure.
2. Prioritize request validation, JSON and key compatibility, acknowledgement timing, and the behavior callers see when the broker is unavailable. Check the Flink consumer if the event payload or topic settings change.
3. Map the affected behavior to a test. Distinguish a mocked producer check from a real Kafka check. If proving a gap requires temporarily changing code or configuration, use a scratch checkout and keep the working tree intact.
4. Report the impact, the specific file and line, a minimal fix, and the evidence. Distinguish reproduced results from inferences. Review requests are read-only unless the user also asks for fixes.

Preserve the current Spring and Flink boundary where it serves the behavior. Recommend an architectural change only when you can show what the current design makes hard to verify or maintain.

Adapted from the pinned upstream [code-reviewer](https://github.com/a-pavithraa/springboot-skills-marketplace/blob/40e8d146b3606c1376623fe70155c6bba8417959/plugins/springboot-architecture/skills/code-reviewer/SKILL.md).
