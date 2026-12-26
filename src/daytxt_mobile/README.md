# Mobile

Android composition root for daytxt. Shared design tokens and components live in [`../clay_dioxus_kit`](../clay_dioxus_kit/README.md).

```sh
nix develop .#android
deno run --allow-all x/daytxt.ts android --install   # builds the APK, with its guests, and installs it over adb
```

`--abi x86_64` builds for an emulator on this machine. `x/daytxt.ts --help` has the rest.
