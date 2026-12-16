# NestRS Socket.IO adapter

Install `IoAdapter` as the application's WebSocket adapter as usual. Before
giving the adapter to the app, opt a namespace into connection authentication:

```rust,ignore
let adapter = IoAdapter::new(gateways, IoAdapterOptions::default())
    .withNamespaceAuth("/notifications", move |authorization| {
        let authenticator = authenticator.clone();
        async move { authenticator.verify_bearer(authorization).await.ok() }
    });
app.useWebSocketAdapter(Arc::new(adapter))?;
```

The adapter chooses `handshake.auth.token` first, then the Authorization
header if the token is absent/null. Missing or rejected credentials produce a
Socket.IO `connect_error`, not a late gateway exception. The transport retains
only the verifier's typed principal, available as
`GatewayClient::verifiedPrincipal::<Principal>()`. An unconfigured namespace
stays open. A configured namespace must be registered at startup. The
application supplies real token verification and resource authorization; the
adapter is not an Auth Server or a replacement for permission checks.

Use `client.joinRoom(server_selected_id)`, `leaveRoom`, or
`emitToRoom(server_selected_id, event, value)` on Socket.IO clients. Derive
authorized room IDs from the verified principal/server policy; do not treat a
room string supplied by a client as authorization. Emission includes all
current members in the same namespace, including the sender if joined. Raw
WebSocket adapters do not support these room operations. Cross-instance room
broadcast, distributed socket state and identity-provider testing are out of
scope.

## Official client fixture

With `socket.io-client@4.8.1` installed in a temporary directory and
`NODE_PATH` pointing at its `node_modules`, run the loopback regression:

```sh
cargo test -p nestrs-platform-socket-io --test namespace_auth_room -- --ignored --nocapture
```

## Release order

The dedicated `release-socketio.yml` workflow stages only the two Socket.IO
packages. Before merge its locked tests pair the candidate sources locally.
On upstream `main`, Trusted Publishing releases WebSockets first, waits for
the exact version to be indexed, and builds/tests/packages the platform
against that exact registry release before publishing it. Configure both
crates' Trusted Publishers for `nestrust/nestrs-nest`, workflow
`release-socketio.yml`.
