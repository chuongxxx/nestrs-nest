# nestrs-common

Shared NestRS HTTP exceptions and validation pipes. Rust 1.90+ is required.

Run `cargo add nestrs-common` and import it as `nest_common`. For example:

```rust
use nest_common::exceptions::BadRequestException;
let _error = BadRequestException::new("Invalid request");
```

For a runnable server, see the [NestRS Core quickstart](https://github.com/nestrust/nestrs-nest/blob/main/packages/core/README.md).
