# ``CatbirdMLSCore``

The Apple-side wrapper over the Rust `catbird-mls` SDK, shared by the Catbird app and its Notification Service Extension.

## Overview

Rust owns MLS state, SQLCipher storage, sync and Labyrinth backup. CatbirdMLSCore supplies the Apple side: Keychain storage, App Group paths, the Petrel-backed network transport, NSE push processing and Darwin wake-ups. The app and extension share a per-account encrypted database through their App Group.

The `CatbirdMLS` target contains the generated Swift bindings. To build the wrapper with its matching Apple framework, follow the [package build instructions](https://github.com/joshlacal/CatbirdMLSCore#building).
