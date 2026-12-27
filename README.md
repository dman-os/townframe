# > *townframe*

Experimental.

> [!WARNING] 
> #### Dragons
> This repo contains a heap of objectively (and subjectively) bad code and is, in its entirety, designated POC/it-works-sometimes quality.
> A big reason for that is because I'm responsible for it but also, a majority of it is vibecoded.

> [!NOTE] 
>
> #### what's in the oven ‍‍👩🏿‍🍳?
> 
> - Our first feature!
> - Agent sandboxing/orchestration.

## 🌞 Daybook 

Daybook is an experiental attempt to build to build a "notes app" heavily informed by my tastes and capabilites.

It currently consists of:
- WIP Dioxus app, daytxt [^](./src/daytxt_core/)
- A node that keeps and syncs its documents, and `day`, the CLI for it [^](./src/day_cli/)

## Running it

You need [Nix](https://nixos.org/download/) with flakes, and patience: the first run downloads and builds a lot.

```sh
nix develop
# the app, on the desktop or in a browser
deno run --allow-all x/daytxt.ts desktop
deno run --allow-all x/daytxt.ts web
# the CLI
cargo r -p day_cli -- --help
```

## Where to start reading

- [src/README.md](./src/README.md): the crates, and which to read first.
- [CONTRIBUTING.md](./CONTRIBUTING.md): getting set up, and the code style.
- [AGENTS.md](./AGENTS.md): the rules for the work itself, and an index of everything else.
- [docs/README.md](./docs/README.md): decision records and working notes.

## Why?

I think tools like these tend to be highly personal to each person and I recommend everyone try to build one for themselves.
Either from scratch as is foolishly done here or by customizing an existing platform like Obsidian, Emacs, Notion and so forth.

Specifically, daybook design is informed by tech I find shiny, gaps I see in the current landscape and my personal politics.

- Shiny tech
  - Everything that is and around LLMs.
  - Uses Automerge for an offline and local-first experience.
  - Uses Dioxus for a reliable experience on Android, desktop and the web.
  - Leverage WASM for plugins. 
- Gaps
  - Emacs/Vim
    - State-of-the-art editing experience
    - Pre-mobile tech
  - Notion 
    - Excellent design 
    - Proprietary
    - Questionable performance on Android
  - Obsidian 
    - Excellent sensibilities
    - The plugins seem insecure
    - Collaboration is secondary?
    - Proprietary
    - Questionable performance on Android
- Politics
  - I'm an adblock person.

Right now, it's in the early experimentation phase trying to prove out tech foundations.
There are zero features implemented.

### Prior art | Giant shoulders

- [Patchwork](https://www.inkandswitch.com/patchwork)
  - The lab's entire corpus really.
- [Obsidian](https://obsidian.md/)
  - Local-first.
  - File first.
  - Easy portability with minimal lock-in.
- [Notion](https://www.notion.so/)
  - Great usablitiy that's accessible.
  - World class collaboration.
- [Org mode](https://orgmode.org/)
  - Excellent power user design.
  - Unix sensibilities.
- [Anytype](https://anytype.io/)
  - Encrypted offline-first with sync/collaboration
- TODO: mention more

### Points of research and experimentation

More details can be found in the [design docs](./docs/DEVDOC/design.md) but actively undecided questions include:

- ~~Local~~ Privacy friendly machine learning use
  - If I want to, I ought to be able to self-host for for me and mine.
- Mobile first design
  - I and many others just won't use it unless it's easily usable on the go.
- Long term sustainablity
  - How to become sustainable without relying on VC and its consequences.
- Long term use
  - How can I have the whole or parts of the system convincingly useful even on my deathbed.
  - Using local-first design where the server is optional is a big help here.
- Extensible document store/design
  - A lot of solutions here rely on webtech to support maximum programmability.
    - How to adapt that while previous constraints hold?
  - One early intiution is that we shouldn't adapt a single document format like markdown as a default and allow generic documents.
