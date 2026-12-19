# Agent guide

## Git commit messages

- Use Conventional Commits: `type(scope): subject`, with `feat`, `fix`,
  `refactor`, `test`, `docs`, `build`, `ci` or `chore` as the type. The subject
  is imperative, lower case and short; the body says what changed and why.
- Never put a task or row id such as `T123` in a commit message (subject or
  body). Those ids belong to one developer's local agentboard; every other
  developer's checkout cannot resolve them. Describe the change in words.
