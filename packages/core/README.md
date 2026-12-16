# nestrs-nest

Native Rust port of NestJS Core v12.6.3. Rust 1.90 or newer is required.

## Run a health endpoint

Create a project with `cargo new hello-nestrs`, then add to `Cargo.toml`:

```toml
[dependencies]
nestrs-nest = "0.2.4"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }
```

Put this in `src/main.rs`:

```rust,ignore
use nest_core::{Controller, Module, NestFactory, NestFactoryOptions};

#[derive(Default)]
struct HealthController;

#[Controller("health")]
impl HealthController {
    #[Get("")]
    fn health(&self) -> &'static str {
        "ok"
    }
}

#[Module(controllers = [HealthController])]
#[derive(Default)]
struct AppModule;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = NestFactory::createHttp(AppModule, NestFactoryOptions::default()).await?;
    app.listenWithOptions(3000, "127.0.0.1", Default::default())
        .await?;
    tokio::signal::ctrl_c().await?;
    Ok(())
}
```

Run `cargo run`, then `curl http://127.0.0.1:3000/health`. Press Ctrl+C to stop.

The Cargo package is `nestrs-nest`; import it as `nest_core`.
Use `nestrs-common` (`nest_common`) for shared HTTP exceptions and pipes.
Explicit DTO validation and Swagger return inference are separate options.

[Source, examples and release setup](https://github.com/nestrust/nestrs-nest#readme)


## Import the discovery module

Import the built-in module by type with `#[Module(imports = [DiscoveryModule])]`.
Its exported `DiscoveryService` remains available through constructor DI.
Applications using `DiscoveryModule::definition()` continue to work.
