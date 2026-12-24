# Surface study

Status: Study. `flat` is decided as the default; every other surface is a proposal.
Owner: Clay / Daytxt
Scope: Looks for daytxt's surfaces and type, on static copies of its screens.
Updated: 2026-12-24

Seven ways for daytxt to have depth, and five typefaces, on the same few screens. It is a page to
look at, not part of the app. It is kept because most of these are candidates for looks a person can
choose once daytxt can be changed from inside.

```sh
PORT=8123 deno run --allow-net --allow-read --allow-env docs/scratch/surface-study/serve.ts
```

The state is in the address after `#`, so a combination can be linked to, for example
`#surface=bound&type=goudy&view=drawer&theme=dark`. The plates and Goudy Bookletter are read from the
app. The other faces are in `fonts/`, all under the SIL Open Font License (`fonts/OFL.txt`).

## Surfaces

| Surface | What gives it depth | Where it stands |
| --- | --- | --- |
| `flat` | Nothing: one sheet, and words that underline | The app's default |
| `bound` | The gutter between two facing pages, the edges of the leaves, details as a fold-out | New, not judged yet. No texture, so it could sit near the default |
| `mount` | A picture mount: content behind a window with a bevelled cut | New, not judged yet. No texture |
| `pressed` | Relief in one thick sheet, lit from where the pointer is | The idea is good. The tiled paper texture looked like an old website and is gone; not a default |
| `sheets` | Loose sheets with torn edges, the last opened on top | Earmarked. Interesting, too gaudy for a default |
| `cards` | A card index; the open card and its tab are one piece | Not judged |
| `tissue` | The guard over a plate, held clear by the pointer | Not judged. Blurs the whole page, so it needs measuring before use |

## What the app took

- Goudy Bookletter 1911 for everything.
- The line under a word, drawn from left to right on hover and kept under the place you are.
- The dark colours.

## Before one becomes a real surface

- A surface is a theme layer: tokens and rules over the same markup. What it needs from the markup
  (an element for the gutter, or for the window) should be a named part, not a selector that guesses.
- `pressed` moves its light with the pointer through two custom properties on the root. That restyles
  the page on every move and is fine here; in the app it needs measuring.
- None of this has been tried on the native renderer, which may lack masks, blurs and 3D transforms.
