// The app's screens with written-in content, so that a surface or a face is judged on the page it
// is for. The state is in the hash: a combination can be linked to and the browser's back works.
const drawers = [
  {
    name: "Field notes",
    plate: ["gentiana", "Gentiana lutea", "Great yellow gentian"],
    role: "Owner",
    notes: [
      [
        "Gentian, after the thaw",
        "The blue ones are a week behind the yellow this year. On the north face the snow lay until the ninth, and where it went last the leaves are already up, still folded.\n\nThe root is as thick as my wrist. I left it.\n\nReturn on the twentieth with the small press.",
      ],
      [
        "Monkshood by the upper stream",
        "Nine stems in one stand, all in shade before noon. The hood hides two nectaries on long stalks; only the garden bee is long enough in the tongue to reach them.\n\nWash hands before eating.",
      ],
      [
        "Heartsease in the wheat",
        "Three colours on one plant. The older flowers are paler, so the plant can be read like a calendar from the bottom up.",
      ],
      [
        "Comfrey: how the cyme uncoils",
        "The flowers open one a day along a stem rolled like a fern. Drawn on four consecutive mornings, the coil loses about a quarter turn each time.",
      ],
      [
        "Dandelion clocks, counted",
        "A hundred and eighty-three seeds on the first head, a hundred and seventy-one on the second. No wind in the room and still two let go while I counted.",
      ],
    ],
  },
  {
    name: "Letters",
    plate: ["symphytum", "Symphytum officinale", "Comfrey"],
    role: "Owner",
    notes: [
      [
        "To the seed merchant",
        "Of the forty packets, two were empty and one was labelled twice. I enclose both labels.",
      ],
      [
        "To Edith, about the lens",
        "It arrived whole. At ten diameters the hairs on the leaf are hooked, exactly as you said they would be.",
      ],
    ],
  },
  {
    name: "Garden, shared",
    plate: ["viola", "Viola tricolor", "Heartsease"],
    role: "Can edit",
    notes: [
      [
        "What we sowed in March",
        "Lettuce under glass, peas along the wall, and the row nobody labelled.",
      ],
      [
        "Frost, and what it took",
        "The dahlias. Everything else came back within the week.",
      ],
    ],
  },
  {
    name: "Poisons",
    plate: ["atropa", "Atropa belladonna", "Deadly nightshade"],
    role: "Can read",
    notes: [
      [
        "Nightshade is not one plant",
        "Atropa has single berries on short stalks; Solanum has clusters. People have died of the difference.",
      ],
    ],
  },
];
const surfaces = {
  flat: ["flat", "What the app has: one sheet, and words that underline."],
  bound: [
    "bound",
    "Two facing pages. The only depth is the binding between them and the edges of the leaves; details fold in from the side like a large plate.",
  ],
  mount: [
    "mount",
    "A picture mount. The app is the board, and what you read is behind a window cut in it with a bevelled edge.",
  ],
  pressed: [
    "pressed",
    "Printed from a copper plate, without the paper texture it had. Things are sunk into thick paper or raised out of it, and the light on their edges follows your pointer.",
  ],
  sheets: [
    "sheets",
    "Loose sheets with torn edges on a blotter. What you opened last lies on top, and a row lifts as a slip of paper.",
  ],
  cards: [
    "cards",
    "A card index. The open card and its tab are one piece; the others wait behind it and slide out under your pointer.",
  ],
  tissue: [
    "tissue",
    "The tissue guard over a plate in an old book. Text sits on the tissue, and your pointer holds it against the plate.",
  ],
};
const types = {
  newsreader: [
    "newsreader",
    "Newsreader for everything, as the app had it first.",
  ],
  goudy: [
    "goudy 1911",
    "What the app has: Goudy Bookletter 1911, from Kennerley, cut that year. Round and even, in one weight, with no bold and no italic.",
  ],
  standard: [
    "old standard",
    "Old Standard, after the scientific printing of about 1900, over Alegreya Sans. The closest to a real flora.",
  ],
  ysabeau: [
    "ysabeau",
    "Ysabeau, a sans with Garamond’s bones. No serifs, and still a book.",
  ],
  franklin: [
    "franklin",
    "Libre Franklin, after the 1902 Franklin Gothic, for what you press; Newsreader for what you read. A museum label.",
  ],
};
const root = document.documentElement;
const $ = (selector) => document.querySelector(selector);
const state = {
  surface: "flat",
  type: "goudy",
  theme: "light",
  view: "drawer",
  drawer: 0,
  note: 0,
  over: false,
};

const button = (label, act, { cls = "", current = false } = {}) =>
  `<button type="button" class="${cls}" data-act='${JSON.stringify(act)}' ${current ? 'aria-current="true"' : ""}>${label}</button>`;
const figure = ([file, species, name]) =>
  `<figure class="plate"><img src="/plates/${file}.webp" alt=""><figcaption><i>${species}</i><span>${name}</span></figcaption></figure>`;

function draw() {
  const { surface, type, theme, view } = state;
  const drawer = drawers[state.drawer];
  const note = drawer.notes[state.note] ?? drawer.notes[0];
  Object.assign(root.dataset, { surface, type, view, theme, over: state.over });
  $(".under img").src =
    `/plates/${view === "home" ? "aconitum" : drawer.plate[0]}.webp`;
  $(".side").innerHTML =
    [
      ["home", { view: "home" }, view === "home"],
      ["cabinet", { view: "drawer" }, view !== "home"],
      ["layout", {}, false],
      ["settings", {}, false],
      ["theme lab", {}, false],
    ]
      .map(([label, act, current]) =>
        button(label, act, { cls: "word", current }),
      )
      .join("") +
    button(
      theme === "dark" ? "light mode" : "dark mode",
      { theme: theme === "dark" ? "light" : "dark" },
      { cls: "word do foot" },
    );
  $(".home").innerHTML =
    view !== "home"
      ? ""
      : `
    <img class="day-plate" src="/plates/aconitum.webp" alt="">
    <h1>Thursday</h1><p class="date">24 December 1903</p>
    <nav class="places" aria-label="Entry points">${[
      "cabinet",
      "layout",
      "settings",
      "theme lab",
    ]
      .map((label) =>
        button(
          `<span>${label}</span>`,
          label === "cabinet" ? { view: "drawer" } : {},
          { cls: "place" },
        ),
      )
      .join("")}</nav>`;
  $(".list").innerHTML =
    view === "home"
      ? ""
      : view === "drawer"
        ? `
    <header><h2>Cabinet</h2>${button("join", {}, { cls: "word do" })}${button("new drawer", {}, { cls: "word do" })}</header>
    <nav class="rows" aria-label="Drawers">${drawers
      .map((each, i) =>
        button(
          `<span>${each.name}</span><small>${each.role}</small>`,
          { drawer: i, note: 0 },
          { cls: "row", current: i === state.drawer },
        ),
      )
      .join("")}</nav>`
        : `
    <header><h2>${drawer.name}</h2></header>
    <nav class="rows" aria-label="Notes">${drawer.notes
      .map(([title], i) =>
        button(
          `<span>${title}</span>`,
          { note: i },
          { cls: "row", current: i === state.note },
        ),
      )
      .join("")}</nav>`;
  $(".page").innerHTML =
    view === "home"
      ? ""
      : view === "drawer"
        ? `
    <header><h2>${drawer.name}</h2>${button("new note", {}, { cls: "word do" })}${button("details", { over: true }, { cls: "word do" })}</header>
    <div class="actions tabs">${button("notes", {}, { cls: "word", current: true })}${button("all documents", {}, { cls: "word" })}${button("people", {}, { cls: "word" })}</div>
    <nav class="rows" aria-label="Notes">${drawer.notes
      .map(([title], i) =>
        button(
          `<span>${title}</span>`,
          { view: "note", note: i },
          { cls: "row" },
        ),
      )
      .join("")}</nav>
    ${figure(drawer.plate)}`
        : `
    <header>${button("back", { view: "drawer" }, { cls: "word do" })}<span class="gap"></span>${button("edit", {}, { cls: "word do" })}${button("details", { over: true }, { cls: "word do" })}</header>
    <article><h1>${note[0]}</h1>${note[1]
      .split("\n\n")
      .map((text) => `<p>${text}</p>`)
      .join("")}</article>`;
  $(".over").innerHTML = `
    <header><h2>Details</h2>${button("close", { over: false }, { cls: "word do" })}</header>
    <dl><dt>Drawer</dt><dd>${drawer.name}</dd><dt>Your access</dt><dd>${drawer.role}</dd>
    <dt>Kept on</dt><dd>This device and the relay in the hall</dd><dt>Last changed</dt><dd>This morning, by you</dd></dl>
    <div class="actions">${button("invite someone", {}, { cls: "word do" })}${button("open this exact version", {}, { cls: "word do" })}</div>`;
  $(".over").inert = !state.over;
  $(".note").textContent = `${surfaces[surface][1]} ${types[type][1]}`;
  for (const [key, choices] of [
    ["surface", surfaces],
    ["type", types],
  ]) {
    $(`[data-key=${key}]`).innerHTML = Object.entries(choices)
      .map(([id, [label]]) =>
        button(label, { [key]: id }, { current: state[key] === id }),
      )
      .join("");
  }
}

function read() {
  for (const [key, value] of new URLSearchParams(location.hash.slice(1))) {
    if (key in state)
      state[key] =
        typeof state[key] === "number"
          ? Number(value)
          : typeof state[key] === "boolean"
            ? value === "true"
            : value;
  }
  if (!(state.surface in surfaces)) state.surface = "flat";
  if (!(state.type in types)) state.type = "goudy";
  draw();
}
addEventListener("hashchange", read);
document.addEventListener("click", (event) => {
  const act = event.target.closest("[data-act]");
  if (!act) {
    if (state.over && !event.target.closest(".over, .dock"))
      go({ over: false });
    return;
  }
  const label = act.textContent;
  go(JSON.parse(act.dataset.act));
  // The page is drawn again, so focus goes to the control that was pressed, if it is still there.
  [...document.querySelectorAll("button")]
    .find((each) => each.textContent === label)
    ?.focus({ preventScroll: true });
});
addEventListener("keydown", (event) => {
  if (event.key === "Escape" && state.over) go({ over: false });
});
function go(change) {
  if ("view" in change || "surface" in change)
    Object.assign(state, { over: false });
  Object.assign(state, change);
  location.hash = new URLSearchParams(state).toString();
}

// Where the light comes from and where the pointer is, for the surfaces that answer to them.
if (
  matchMedia("(pointer: fine)").matches &&
  !matchMedia("(prefers-reduced-motion: reduce)").matches
) {
  addEventListener(
    "pointermove",
    ({ clientX: x, clientY: y }) => {
      root.style.setProperty("--lx", ((2 * x) / innerWidth - 1).toFixed(3));
      // Never from below: light from under a page reads as a dent where there is a bump.
      root.style.setProperty("--ly", (-1 + (0.6 * y) / innerHeight).toFixed(3));
      root.style.setProperty("--px", `${x}px`);
      root.style.setProperty("--py", `${y}px`);
    },
    { passive: true },
  );
}
new ResizeObserver(([{ target }]) =>
  root.style.setProperty("--dock", `${target.offsetHeight}px`),
).observe($(".dock"));
read();
