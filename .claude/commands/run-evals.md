---
description: Run tests and the eval suite, then summarize regressions
argument-hint: [agent: rules|naive|llm]
---
Run `make test`, then `triage-lab eval --agent <agent>`, where <agent> is "$ARGUMENTS" (use
`rules` if that is empty).
Summarize: pass/fail of tests, mean score, and for every scenario below 0.9 explain why
(which scoring component dropped, any hard-fail). Do NOT edit scoring or scenarios to make
numbers go up. If something looks like a genuine harness bug, say so and propose a fix instead.
