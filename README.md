# EOS Transport for PurrNet Lion

[Epic Online Services](https://dev.epicgames.com/en-US/services) peer-to-peer transport for [PurrNet Lion](https://github.com/PurrNet/PurrNet). No relay to host.

## Install

1. In Unity, open **Tools > PurrNet > PurrNet Packages** and install **EOS Transport**. Or add it by git URL in the Package Manager:

   ```
   https://github.com/PurrNet/PurrNetEOSTransport.git?path=/Assets/EOSTransport#release
   ```

2. Add the [PlayEveryWare EOS Plugin](https://github.com/PlayEveryWare/eos_plugin_for_unity_upm) by git URL. The transport only compiles once it's in:

   ```
   https://github.com/PlayEveryWare/eos_plugin_for_unity_upm.git
   ```

3. Enter your Epic product credentials under **Tools > EOS Plugin > EOS Configuration**.

For the development version, use `#dev` instead of `#release`.

## Use

1. Add `EOSTransport` to your `NetworkManager`.
2. Set the same `socketName` on every player. Any text works.
3. On clients, set `remoteProductUserId` to the host's EOS Product User ID.
4. Call `StartServer()` to host or `StartClient()` to join.

A host can also call `StartClient()` on the same `NetworkManager`. That connection stays in-process and skips EOS.

## Links

[Transports](https://purrnet.dev/docs/systems-and-modules/transports) · [Discord](https://discord.gg/HnNKdkq9ta) · [MIT license](./LICENSE)

Forked from [`quentinleon/PurrNetEOSTransport`](https://github.com/quentinleon/PurrNetEOSTransport) (MIT, © 2025 Quentin Leon) and rewritten.
