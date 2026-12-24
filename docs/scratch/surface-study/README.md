# Surface study

Status: Study. `flat` is decided as the default; every other surface is a proposal.
Owner: Clay / Daytxt
Scope: Looks for daytxt's surfaces and type, on static copies of its screens.
Updated: 2026-12-24

Seven ways for daytxt to have depth, five typefaces, and two machines, on the same few screens. It is a page to
look at, not part of the app. It is kept because most of these are candidates for looks a person can
choose once daytxt can be changed from inside.

```sh
PORT=8123 deno run --allow-net --allow-read --allow-env docs/scratch/surface-study/serve.ts
```

The state is in the address after `#`, so a combination can be linked to, for example
`#surface=bound&type=goudy&view=drawer&theme=dark`. The plates and Goudy Bookletter are read from the
app. The other faces are in `fonts/`, all under the SIL Open Font License (`fonts/OFL.txt`, and
`fonts/RoutedGothic-LICENSE.md` for Routed Gothic).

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

## Instruments

`instruments.html` is the same screens as two machines of the 1950s instead of a book. Neither is
judged yet. Both are lettered in Routed Gothic, after the round cutter such things were engraved with.
Nothing on them is only for show, and there is no leather or metal texture, only light on edges.

| | `calculator`: the Curta, or "math grenade" | `camera`: a rangefinder |
| --- | --- | --- |
| Where you are | A red knob in a slot, which can be dragged | A red mark on an engraved scale, which can be dragged |
| What you press | Raised keys | Coloured engraving, as a lens has its second scale |
| Home | One turn of the crank is one day; the counter shows how many; the side ring clears to today | A milled dial goes to a day; its middle changes light and dark, as daylight and lamp light |
| A drawer | The engraved base plate: name, count, number | A lens: its coating is the drawer's, its iris is open as far as you are let in |
| Opening a note | Nothing special | Frame lines close in, and the title's second picture slides over the first |
| Light and dark | The grey body and the black one | Chrome, and black paint with brass at the edge |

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
