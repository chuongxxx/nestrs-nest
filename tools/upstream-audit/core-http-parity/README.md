# NestJS 12.6.3 behavioral fixtures

These fixtures compare the response and exception filter actually selected by
NestJS 12.6.3 (Express) with NestRS (Hyper). No Node or npm package is needed
to run the Rust tests; the reference outputs are checked in.

Regenerate the outputs using Node.js 24.24.0 in a POSIX shell from the repository
root. Store the reference packages outside the Git worktree:

```sh
reference="$(mktemp -d)"
npm --prefix "$reference" install --no-audit --no-fund \
  @nestjs/common@12.6.3 @nestjs/core@12.6.3 @nestjs/platform-express@12.6.3 \
  reflect-metadata@0.2.2 rxjs@7.8.2 class-validator@0.14.3 class-transformer@0.5.1

NODE_PATH="$reference/node_modules" node tools/upstream-audit/core-http-parity/fixture.cjs \
  > packages/core/tests/fixtures/core_http_parity.json
NODE_PATH="$reference/node_modules" node tools/upstream-audit/common-validation-parity/fixture.cjs \
  > packages/common/tests/fixtures/validation_stop_first.json

cargo test -p nestrs-nest --test http_network express_error_and_filter_parity
cargo test -p nestrs-common --test runtime_contract validation_stop_at_first_error_is_per_property
```

The socket test runs the same golden cases on one runtime worker and on four
workers with overlapping requests. Tests compare every JSON field and the
selected exception type, not just the HTTP code.

Native JSON decoding intentionally does not repeat body fragments in errors.
Deterministic syntax diagnostics use the reference offset and message when
recognized; other malformed syntax is rejected with a typed 400 and a safe
fallback message. The fixtures do not claim that all Hyper and Express
messages are identical.

Native DTO types still require explicit validation registration. A custom
validator package owns the interpretation of validation options and returns
a tree of errors. The built-in validator-crate bridge implements
`stopAtFirstError` per property without discarding other properties.
