#!/usr/bin/env bash
# Fails when a lib.rs or mod.rs under crates/ defines something: those files
# hold only docs, attributes, `mod`/`use` lines, trait definitions and type
# aliases (style/api.md, "Module files"). Prints file:line for each item
# definition at the start of a line. No build needed.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

status=0
while IFS= read -r file; do
  if grep -nE '^(pub(\([a-z:]+\))? )?(async )?(unsafe )?(fn|impl|struct|enum|union|const|static|macro_rules!|thread_local!)[ <({!]' "$file" \
      | sed "s|^|$file:|"; then
    status=1
  fi
done < <(git ls-files --cached --others --exclude-standard 'crates/*lib.rs' 'crates/*mod.rs')
exit "$status"
