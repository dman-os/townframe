// The app's screens as two machines of the 1950s: a Curta calculator (the "math grenade"), and a
// camera, either held so that it fills the window or standing on a pale bench. Nothing on them is only for show: the dials hold a date that can be turned,
// every list is a scale with a mark at the open item, and a drawer's lens says who may do what.
import { drawers } from "./content.js";
import { cover, shine } from "./covering.js";

const devices = {
  calculator: {
    label: "calculator",
    themes: ["black", "grey"],
    note: "The Curta. Lists are slots with a knob at the open item, and you can drag the knob. On Home one turn of the crank is one day, backwards too, and the ring at the side clears it to today.",
  },
  camera: {
    label: "camera, covered",
    themes: ["black paint", "chrome"],
    note: "You are holding the camera. The rough covering is only where there is nothing to read; words are on smooth panels let into it. Move the pointer over it: the light follows.",
  },
  bench: {
    label: "camera, on a pale bench",
    themes: ["evening", "daylight"],
    note: "The camera is on the table in front of you. The app is the plain table, and the one dark, rough thing on it is the day or the drawer.",
  },
};
const places = ["cabinet", "layout", "settings", "theme lab"];
const root = document.documentElement;
const $ = (selector) => document.querySelector(selector);
const state = {
  device: "bench",
  theme: "light",
  view: "home",
  drawer: 0,
  note: 0,
  tab: "notes",
  over: false,
};
const DAY = 86_400_000;
const today = new Date(new Date().setHours(12, 0, 0, 0));
// Days from today that the dial or the crank has been turned to.
let turned = 0;

const button = (label, act, { cls = "", current = false } = {}) =>
  `<button type="button" class="${cls}" data-act='${JSON.stringify(act)}' ${current ? 'aria-current="true"' : ""}><span>${label}</span></button>`;
// A list as a scale: the rows, the track beside them, and the mark at the current one.
const scale = (name, rows, cls = "") =>
  `<div class="scale ${cls}" data-scale="${name}">${rows.join("")}<i class="track"></i><i class="mark"></i></div>`;
const id = (index) => ["zLgyq4cL", "z2NWns4D", "z5hUPyJA", "z7LiAz6u"][index];

// ---- Drawing helpers. Angles are clockwise from twelve o'clock. ----
const polar = (r, angle) => {
  const a = ((angle - 90) * Math.PI) / 180;
  return [r * Math.cos(a), r * Math.sin(a)].map((n) => n.toFixed(2)).join(" ");
};
const arc = (r, from, to) =>
  `M ${polar(r, from)} A ${r} ${r} 0 ${Math.abs(to - from) > 180 ? 1 : 0} ${to > from ? 1 : 0} ${polar(r, to)}`;
const ticks = (count, from, to, cls = "") =>
  Array.from(
    { length: count },
    (_, i) =>
      `M ${polar(from, (i * 360) / count)} L ${polar(to, (i * 360) / count)}`,
  )
    .map((d) => `<path class="tick ${cls}" d="${d}"/>`)
    .join("");
// Milling: the cut between two teeth, the lit edge beside it, and the cuts across them.
const milled = (r, width, teeth, rows = 1) => {
  const pitch = (2 * Math.PI * r) / teeth;
  return `<circle class="mill-lit" r="${r}" stroke-width="${width}" stroke-dasharray="${pitch * 0.14} ${pitch * 0.86}" stroke-dashoffset="${-pitch * 0.42}"/>
    <circle class="mill-shade" r="${r}" stroke-width="${width}" stroke-dasharray="${pitch * 0.42} ${pitch * 0.58}"/>
    ${Array.from(
      { length: rows - 1 },
      (_, i) => r - width / 2 + ((i + 1) * width) / rows,
    )
      .map((at) => `<circle class="mill-ring" r="${at}"/>`)
      .join("")}`;
};
// The turned metal under a drawing. It is not part of the drawing, because when a part turns the
// light on it stays where it is.
const turnedMetal = (kind, r) =>
  `<i class="metal ${kind}" style="inset: ${(50 - r / 4.4).toFixed(2)}%"></i>`;
const svg = (body, label = "") =>
  `<svg viewBox="-220 -220 440 440" ${label ? `role="group" aria-label="${label}"` : 'aria-hidden="true"'}>${body}</svg>`;

// One window of a register: a strip of digits behind it, which rolls to the one that shows.
let windows = 0;
const digit = (angle, r, flip) => {
  const clip = `w${windows++}`;
  return `<g transform="rotate(${angle}) translate(0 ${-r}) ${flip ? "rotate(180)" : ""}">
    <clipPath id="${clip}"><rect x="-11" y="-15" width="22" height="30" rx="2.5"/></clipPath>
    <rect class="window" x="-11" y="-15" width="22" height="30" rx="2.5"/>
    <g clip-path="url(#${clip})"><g class="strip">${Array.from(
      { length: 10 },
      (_, n) => `<text y="${n * 32 + 8}">${n}</text>`,
    ).join(
      "",
    )}</g></g><rect class="window-edge" x="-11" y="-15" width="22" height="30" rx="2.5"/></g>`;
};

function calculatorTop() {
  windows = 0;
  // Day, month and year in the result register; turns of the crank in the counter below.
  const date = [-72, -54, -28, -10, 16, 34, 52, 70];
  const turns = [225, 207, 189, 171, 153, 135];
  const beads = [-41, 3];
  return `<div class="dial calculator-top">${turnedMetal("grip", 217)}${turnedMetal("deck", 185)}${turnedMetal("hub", 116.5)}${svg(
    `
    ${milled(201, 31, 104, 3)}
    <circle class="edge" r="185"/><circle class="edge dark" r="183"/>
    <path class="rail" d="${arc(172, -78, 76)}"/>
    ${beads.map((a) => `<circle class="bead" r="4.2" transform="rotate(${a}) translate(0 -172)"/>`).join("")}
    ${date.map((a) => digit(a, 144, false)).join("")}
    ${turns.map((a) => digit(a, 144, true)).join("")}
    <path class="engraved" d="M ${polar(120, 0)} l -5 11 l 10 0 z"/>
    <circle class="edge" r="117"/><circle class="edge dark" r="114"/>
    ${ticks(36, 104, 110)}
    <g class="lever" role="button" tabindex="0" aria-label="Clear to today" data-clear>
      <path class="lever-arm" d="M ${polar(178, -52)} L ${polar(210, -52)}"/>
      <circle class="lever-ring" r="17" transform="rotate(-52) translate(0 -228)"/><circle class="lever-hit" r="26" transform="rotate(-52) translate(0 -224)"/>
    </g>
    <g class="crank" role="slider" tabindex="0" aria-label="Day" aria-valuemin="-3650" aria-valuemax="3650" data-crank>
      <path class="crank-arm" d="M -17 6 L -13 -84 A 13 13 0 0 1 13 -84 L 17 6 A 17 17 0 0 1 -17 6 Z"/>
      <circle class="crank-hub" r="24"/><circle class="screw" r="8"/><path class="slot" d="M -6 -4 L 6 4"/>
      <g transform="translate(0 -84)"><circle class="mill-base" r="20" stroke-width="5"/>${milled(20, 5, 34)}<circle class="crank-knob" r="18"/><path class="crank-shine" d="${arc(12, -75, 5)}"/></g>
    </g>`,
    "Calendar",
  )}</div>`;
}

const months = [
  "jan",
  "feb",
  "mar",
  "apr",
  "may",
  "jun",
  "jul",
  "aug",
  "sep",
  "oct",
  "nov",
  "dec",
];
function cameraDial() {
  return `<div class="dial camera-dial">${turnedMetal("seat", 232)}${turnedMetal("deck", 206)}${turnedMetal("grip", 138)}${svg(
    `
    <circle class="edge" r="205"/>
    ${Array.from({ length: 31 }, (_, i) => `<text class="figure" transform="rotate(${(i * 360) / 31}) translate(0 -174)">${i + 1}</text>`).join("")}
    ${ticks(31, 151, 163)}
    <g class="days-knob" role="slider" tabindex="0" aria-label="Day" aria-valuemin="-3650" aria-valuemax="3650" data-dial>
      <circle class="mill-hit" r="126" stroke-width="26"/>${milled(126, 24, 84)}
      <path class="index" d="M -7 -136 L 0 -149 L 7 -136 Z"/>
    </g>
    <circle class="recess" r="114"/>
    ${months.map((m, i) => `<text class="figure small" transform="rotate(${i * 30}) translate(0 -91)">${m}</text>`).join("")}
    <g class="light" role="button" tabindex="0" aria-label="Change between daylight and lamp light" data-light>
      <circle class="knob-shadow" r="70" cy="3"/>
      <g class="month-index"><circle class="metal-face" r="70"/><path class="index" d="M -6 -68 L 0 -79 L 6 -68 Z"/></g>
      <g class="light-turn">
        <path class="day-half" d="M -58 0 A 58 58 0 0 1 58 0 Z"/><path class="lamp-half" d="M 58 0 A 58 58 0 0 1 -58 0 Z"/>
        <rect class="light-bar" x="-62" y="-3.5" width="124" height="7"/>
        <g class="sign"><path d="${[-72, -48, -24, 0, 24, 48, 72].map((a) => `M ${polar(25, a)} L ${polar(45, a)}`).join(" ")}" transform="translate(0 -6)"/><path d="M -17 -9 A 17 17 0 0 1 17 -9 Z" class="solid"/></g>
        <g class="sign" transform="rotate(180)"><path class="solid" d="M -6 -17 C -6 -24 -15 -27 -15 -37 A 15 15 0 0 1 15 -37 C 15 -27 6 -24 6 -17 Z" transform="translate(0 -3)"/><path d="M -5.5 -15 h 11 M -4 -11 h 8"/></g>
      </g>
    </g>`,
    "Calendar",
  )}</div>`;
}

// A drawer's object. The camera's is a lens: its coating is the drawer's, and its iris is open as
// far as you are let in. The calculator's is the base plate, with what the maker engraves there.
function plate(index) {
  const drawer = drawers[index];
  const kept = `${drawer.notes.length} ${drawer.notes.length === 1 ? "note" : "notes"}`;
  if (state.device === "calculator") {
    return `<div class="dial base">${turnedMetal("grip", 217)}${turnedMetal("deck", 185)}${svg(`
      ${milled(201, 31, 104, 3)}<circle class="edge" r="185"/><circle class="edge dark" r="180"/>
      ${[-1, 1].map((side) => `<g transform="translate(0 ${side * 142}) rotate(${side * 34 + 60})"><circle class="screw" r="15"/><path class="slot" d="M -13 0 L 13 0"/></g>`).join("")}
      <defs><path id="base-a" d="${arc(330, -40, 40)}" transform="translate(0 272)"/><path id="base-b" d="${arc(330, 220, 140)}" transform="translate(0 -248)"/></defs>
      <text class="cut big"><textPath href="#base-a" startOffset="50%">${drawer.name}</textPath></text>
      <path class="star" transform="translate(0 6)" d="${Array.from({ length: 10 }, (_, i) => `${i ? "L" : "M"} ${polar(i % 2 ? 21 : 39, i * 36)}`).join(" ")} Z"/>
      <text class="cut figure-in-star" y="13">${drawer.notes.length}</text>
      <text class="cut"><textPath href="#base-b" startOffset="50%">kept on this device</textPath></text>
      <text class="cut small" y="110">${drawer.role} Nº ${id(index)}</text>`)}</div>`;
  }
  const open = { Owner: 74, "Can edit": 50, "Can read": 26 }[drawer.role];
  const blades = Array.from({ length: 10 }, (_, i) =>
    polar(open, i * 36 + open),
  ).join(" L ");
  return `<div class="dial lens" style="--coat: var(--coat-${index})">${turnedMetal("seat", 226)}${turnedMetal("grip", 200)}${svg(`
    ${milled(184, 13, 96)}
    <circle class="step" r="192"/><circle class="step" r="176.5"/>
    <circle class="lens-black" r="172"/><circle class="edge" r="171"/>
    <defs><path id="ring" d="M 0 139 A 139 139 0 1 1 0.01 139"/></defs>
    <text class="ring-text"><textPath href="#ring" startOffset="50%">${drawer.name}</textPath></text>
    <text class="ring-text"><textPath href="#ring" startOffset="21%">${kept}</textPath></text>
    <text class="ring-text"><textPath href="#ring" startOffset="79%">Nr ${id(index)}</textPath></text>
    ${[126, 120, 114].map((r) => `<circle class="barrel" r="${r}"/>`).join("")}`)}<div class="glass"><svg viewBox="-110 -110 220 220" aria-hidden="true"><path class="iris" fill-rule="evenodd" d="M -110 -110 H 110 V 110 H -110 Z M ${blades} Z"/>${Array.from(
    { length: 10 },
    (_, i) =>
      `<path class="blade" d="M ${polar(open, i * 36 + open)} L ${polar(118, i * 36 + open + 62)}"/>`,
  ).join("")}</svg><i class="coat"></i></div></div>`;
}

function draw() {
  const { device, theme, view, tab } = state;
  const drawer = drawers[state.drawer];
  const note = drawer.notes[state.note] ?? drawer.notes[0];
  const home = view === "home";
  Object.assign(root.dataset, {
    device,
    view,
    theme,
    over: state.over,
    body: device === "calculator" ? "calculator" : "camera",
  });
  // What a dial is set in. On the bench that is the camera itself.
  const machine = (dial) =>
    `<div class="machine">${device === "bench" ? '<div class="hide"></div>' : ""}${dial}</div>`;
  $(".side").innerHTML =
    `<b class="brand">daytxt</b><div class="panel">` +
    scale("side", [
      button("home", { view: "home" }, { cls: "row", current: home }),
      ...places.map((label) =>
        button(label, label === "cabinet" ? { view: "cabinet" } : {}, {
          cls: "row",
          current: label === "cabinet" && !home,
        }),
      ),
    ]) +
    `</div><div class="panel foot">${scale(
      "theme",
      ["dark", "light"].map((each, i) =>
        button(
          devices[device].themes[i],
          { theme: each },
          { cls: "row", current: theme === each },
        ),
      ),
    )}</div>`;
  $(".home").innerHTML = !home
    ? ""
    : `${machine(device === "calculator" ? calculatorTop() : cameraDial())}
    <div class="panel nameplate"><h1 class="weekday"></h1><p class="date"></p>
    <nav class="places" aria-label="Entry points">${places.map((label) => button(label, label === "cabinet" ? { view: "cabinet" } : {}, { cls: "word" })).join("")}</nav></div>`;
  $(".list").innerHTML = home
    ? ""
    : view === "note"
      ? `
    <header><h2>${drawer.name}</h2></header>
    <nav class="panel" aria-label="Notes">${scale(
      `notes-${state.drawer}`,
      drawer.notes.map(([title], i) =>
        button(title, { note: i }, { cls: "row", current: i === state.note }),
      ),
    )}</nav>`
      : `
    <header>${button("home", { view: "home" }, { cls: "word narrow" })}<h2>Cabinet</h2>${button("join", {}, { cls: "word" })}${button("new drawer", {}, { cls: "word" })}</header>
    <nav class="panel" aria-label="Drawers">${scale(
      "drawers",
      drawers.map((each, i) =>
        button(
          `${each.name}<small>${each.role}</small>`,
          { view: "drawer", drawer: i, note: 0, tab: "notes" },
          { cls: "row", current: i === state.drawer },
        ),
      ),
    )}</nav>`;
  const tabs = {
    notes: () =>
      `<div class="rows">${drawer.notes.map(([title], i) => button(title, { view: "note", note: i }, { cls: "row" })).join("")}</div>`,
    documents: () =>
      `<div class="rows">${[...drawer.notes.map(([title]) => title), "zD5VHVE3", "zF28tawU"].map((title) => button(title, {}, { cls: "row" })).join("")}</div>`,
    people: () =>
      `<div class="rows"><p class="person">You<small>${drawer.role}</small></p>${state.drawer === 2 ? "<p class='person'>Edith<small>Owner</small></p>" : ""}</div>${
        drawer.role === "Owner"
          ? `<div>${button("invite someone", {}, { cls: "word" })}</div>`
          : ""
      }`,
  };
  $(".page").innerHTML = home
    ? ""
    : view !== "note"
      ? `
    <header>${button("back", { view: "cabinet" }, { cls: "word narrow" })}<h2>${drawer.name}</h2>${drawer.role === "Can read" ? "" : button("new note", {}, { cls: "word" })}${button("details", { over: true }, { cls: "word" })}</header>
    <div class="body"><div class="panel sheet"><div class="tabs">${scale(
      "tabs",
      [
        ["notes", "notes"],
        ["documents", "all documents"],
        ["people", "people"],
      ].map(([key, label]) =>
        button(label, { tab: key }, { cls: "row", current: tab === key }),
      ),
      "across",
    )}</div>
    ${tabs[tab]()}</div>
    ${machine(plate(state.drawer))}</div>`
      : `
    <header>${button("back", { view: "drawer" }, { cls: "word" })}<span class="gap"></span>${button("edit", {}, { cls: "word" })}${button("details", { over: true }, { cls: "word" })}</header>
    <article class="panel sheet"><h1 data-text="${note[0]}">${note[0]}</h1>${note[1]
      .split("\n\n")
      .map((text) => `<p>${text}</p>`)
      .join("")}</article>`;
  $(".over").innerHTML = `
    <header><h2>Details</h2>${button("close", { over: false }, { cls: "word" })}</header>
    <dl><dt>Drawer</dt><dd>${drawer.name}</dd><dt>Your access</dt><dd>${drawer.role}</dd>
    <dt>Kept on</dt><dd>This device and the relay in the hall</dd><dt>Last changed</dt><dd>This morning, by you</dd></dl>
    <div>${button("open this exact version", {}, { cls: "word" })}</div>`;
  $(".over").inert = !state.over;
  $(".note").textContent = devices[device].note;
  $(".choices").innerHTML =
    Object.entries(devices)
      .map(([key, { label }]) =>
        button(
          label,
          { device: key, theme: key === "bench" ? "light" : "dark" },
          { current: key === device },
        ),
      )
      .join("") + `<a href="./">the paper surfaces</a>`;
  if (home) turn(turned, { still: true });
  document.querySelectorAll(".scale").forEach((each) => settle(each));
  cover(device === "bench" ? $(".hide") : $(".desk"), {
    pebbled: device !== "calculator",
    colour: getComputedStyle(root).getPropertyValue("--body"),
  });
  shed();
}

// ---- Scales ----
// Where each mark was, so that it slides from there although the page around it is drawn again.
const marks = new Map();
const along = (element) => element.classList.contains("across");
const centre = (element, row) =>
  along(element)
    ? row.offsetLeft + row.offsetWidth / 2
    : row.offsetTop + row.offsetHeight / 2;
function settle(element) {
  const row = element.querySelector("[aria-current]");
  if (!row) return;
  const key = `${state.device} ${element.dataset.scale}`;
  const mark = element.querySelector(".mark");
  mark.style.transition = "none";
  mark.style.setProperty("--at", `${marks.get(key) ?? centre(element, row)}px`);
  mark.offsetWidth;
  mark.style.transition = "";
  marks.set(key, centre(element, row));
  mark.style.setProperty("--at", `${centre(element, row)}px`);
}
// A mark can be taken hold of. It follows the pointer and falls into the nearest place.
document.addEventListener("pointerdown", (event) => {
  const mark = event.target.closest(".mark");
  if (!mark || event.button) return;
  event.preventDefault();
  const element = mark.parentElement;
  const rows = [...element.querySelectorAll(".row")];
  const box = element.getBoundingClientRect();
  let near;
  const move = ({ clientX, clientY }) => {
    const at = along(element) ? clientX - box.left : clientY - box.top;
    near = rows.reduce((best, row) =>
      Math.abs(centre(element, row) - at) < Math.abs(centre(element, best) - at)
        ? row
        : best,
    );
    const ends = [centre(element, rows[0]), centre(element, rows.at(-1))];
    // Held lightly by each stop: most of the way to the pointer, a little towards the stop.
    const held = Math.min(ends[1], Math.max(ends[0], at));
    mark.style.setProperty(
      "--at",
      `${held + (centre(element, near) - held) * 0.45}px`,
    );
    rows.forEach((row) => row.classList.toggle("near", row === near));
  };
  mark.setPointerCapture(event.pointerId);
  mark.classList.add("held");
  mark.addEventListener("pointermove", move);
  mark.addEventListener(
    "lostpointercapture",
    () => {
      mark.classList.remove("held");
      rows.forEach((row) => row.classList.remove("near"));
      marks.set(
        `${state.device} ${element.dataset.scale}`,
        parseFloat(mark.style.getPropertyValue("--at")),
      );
      (near ?? rows.find((row) => row.ariaCurrent)).click();
      settle(element);
    },
    { once: true },
  );
});

// ---- The day ----
const upright = new Map();
// Turn `element` to `angle` the short way round, so December to January is one step.
function rotate(selector, angle, still) {
  const element = $(selector);
  if (!element) return;
  const last = still ? angle : (upright.get(selector) ?? angle);
  const next = last + ((((angle - last) % 360) + 540) % 360) - 180;
  upright.set(selector, next);
  element.style.rotate = `${next}deg`;
}
function turn(days, { still = false, crank } = {}) {
  turned = Math.max(-3650, Math.min(3650, days));
  const date = new Date(+today + turned * DAY);
  $(".weekday").textContent = date.toLocaleDateString("en-GB", {
    weekday: "long",
  });
  const ago =
    turned === 0
      ? ""
      : Math.abs(turned) === 1
        ? turned > 0
          ? "tomorrow"
          : "yesterday"
        : turned > 0
          ? `in ${turned} days`
          : `${-turned} days ago`;
  $(".date").innerHTML =
    `${date.toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" })}${ago ? `, ${ago} <button type="button" class="word" data-clear><span>today</span></button>` : ""}`;
  $("[role=slider]")?.setAttribute("aria-valuenow", turned);
  $("[role=slider]")?.setAttribute("aria-valuetext", date.toDateString());
  if (state.device !== "calculator") {
    rotate(".days-knob", ((date.getDate() - 1) * 360) / 31, still);
    rotate(".month-index", date.getMonth() * 30, still);
  } else {
    if (crank !== undefined) $(".crank").style.rotate = `${crank}deg`;
    const two = (n) => String(n).padStart(2, "0");
    const shown =
      two(date.getDate()) +
      two(date.getMonth() + 1) +
      date.getFullYear() +
      String(Math.abs(turned)).padStart(6, "0");
    document
      .querySelectorAll(".strip")
      .forEach((strip, i) => (strip.style.translate = `0 ${-32 * shown[i]}px`));
  }
}
let crank = 0;
const crankTo = (days) => {
  crank += (days - turned) * 360;
  turn(days, { crank });
};
const clear = () => {
  if (state.device === "calculator") {
    $(".lever").style.rotate =
      `${360 * (clear.turns = (clear.turns ?? 0) + 1)}deg`;
    crank = Math.round(crank / 360) * 360;
  }
  turn(0, { crank });
};

document.addEventListener("pointerdown", (event) => {
  const handle = event.target.closest("[data-crank], [data-dial]");
  if (!handle || event.button) return;
  event.preventDefault();
  handle.focus({ preventScroll: true });
  const box = handle.ownerSVGElement.getBoundingClientRect();
  const angle = ({ clientX, clientY }) =>
    (Math.atan2(
      clientY - box.top - box.height / 2,
      clientX - box.left - box.width / 2,
    ) *
      180) /
    Math.PI;
  const step = handle.matches("[data-dial]") ? 360 / 31 : 360;
  const from = turned;
  const start = crank;
  let last = angle(event);
  let total = 0;
  const move = (moved) => {
    total += ((((angle(moved) - last) % 360) + 540) % 360) - 180;
    last = angle(moved);
    const days = from + Math.round(total / step);
    if (step === 360) {
      crank = start + total;
      turn(days, { crank });
    } else if (days !== turned) turn(days);
  };
  handle.setPointerCapture(event.pointerId);
  handle.classList.add("held");
  handle.addEventListener("pointermove", move);
  handle.addEventListener(
    "lostpointercapture",
    () => {
      handle.removeEventListener("pointermove", move);
      handle.classList.remove("held");
      if (step !== 360) return;
      // A press without a turn is one turn; anything else runs on to the end of the turn it is in.
      if (Math.abs(total) < 4) {
        crank = start;
        crankTo(from + 1);
      } else {
        crank = start + (turned - from) * 360;
        turn(turned, { crank });
      }
    },
    { once: true },
  );
});
document.addEventListener(
  "wheel",
  (event) => {
    if (!event.target.closest?.(".home .dial")) return;
    event.preventDefault();
    wheel.sum = (wheel.sum ?? 0) + event.deltaY;
    if (Math.abs(wheel.sum) < 40) return;
    const days = turned + Math.sign(wheel.sum);
    wheel.sum = 0;
    if (state.device === "calculator") crankTo(days);
    else turn(days);
  },
  { passive: false },
);
const wheel = {};

// ---- Presses, keys and the address ----
function press(target) {
  if (target.closest("[data-clear]")) return clear(), true;
  if (target.closest("[data-light]"))
    return go({ theme: state.theme === "dark" ? "light" : "dark" }), true;
  return false;
}
document.addEventListener("click", (event) => {
  if (press(event.target)) return;
  const act = event.target.closest("[data-act]");
  if (!act) {
    if (state.over && !event.target.closest(".over, .dock"))
      go({ over: false });
    return;
  }
  const label = act.textContent;
  go(JSON.parse(act.dataset.act));
  [...document.querySelectorAll("button")]
    .find((each) => each.textContent === label && each.checkVisibility())
    ?.focus({ preventScroll: true });
});
addEventListener("keydown", (event) => {
  if (event.key === "Escape" && state.over) return go({ over: false });
  if (
    (event.key === "Enter" || event.key === " ") &&
    event.target.matches?.("g[role=button]")
  ) {
    event.preventDefault();
    const again =
      event.target.dataset.light === undefined
        ? "[data-clear]"
        : "[data-light]";
    press(event.target);
    return $(again)?.focus();
  }
  if (event.target.matches?.("[role=slider]")) {
    const by = { ArrowUp: 1, ArrowRight: 1, ArrowDown: -1, ArrowLeft: -1 }[
      event.key
    ];
    if (!by) return;
    event.preventDefault();
    if (state.device === "calculator") crankTo(turned + by);
    else turn(turned + by);
  }
});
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
  if (!(state.device in devices)) state.device = "bench";
  draw();
}
function go(change) {
  if (!Object.keys(change).length) return;
  if ("view" in change || "device" in change) state.over = false;
  Object.assign(state, change);
  const hash = `#${new URLSearchParams(state)}`;
  if (hash === location.hash) draw();
  else location.hash = hash;
}
addEventListener("hashchange", read);

// ---- The light ----
// One lamp for everything. It hangs at the upper left, or follows the pointer where there is one,
// and it is a little late, as a lamp on an arm is.
const lamp = { x: 0.36, y: 0.16 };
const goal = { ...lamp };
let swinging = 0;
function shed() {
  const x = lamp.x * innerWidth;
  const y = lamp.y * innerHeight;
  root.style.setProperty("--px", `${x.toFixed(1)}px`);
  root.style.setProperty("--py", `${y.toFixed(1)}px`);
  for (const dial of document.querySelectorAll(".dial")) {
    const box = dial.getBoundingClientRect();
    const [dx, dy] = [
      x - box.left - box.width / 2,
      y - box.top - box.height / 2,
    ];
    dial.style.setProperty(
      "--la",
      ((Math.atan2(dx, -dy) * 180) / Math.PI).toFixed(1),
    );
    dial.style.setProperty(
      "--lx",
      Math.max(-1, Math.min(1, (1.6 * dx) / innerWidth)).toFixed(3),
    );
    dial.style.setProperty(
      "--ly",
      Math.max(-1, Math.min(1, (1.6 * dy) / innerHeight)).toFixed(3),
    );
  }
  shine(x, y);
}
function swing() {
  lamp.x += (goal.x - lamp.x) * 0.22;
  lamp.y += (goal.y - lamp.y) * 0.22;
  shed();
  swinging =
    Math.hypot(goal.x - lamp.x, goal.y - lamp.y) > 0.0008
      ? requestAnimationFrame(swing)
      : 0;
}
if (
  matchMedia("(pointer: fine)").matches &&
  !matchMedia("(prefers-reduced-motion: reduce)").matches
) {
  addEventListener(
    "pointermove",
    ({ clientX, clientY }) => {
      Object.assign(goal, {
        x: clientX / innerWidth,
        y: clientY / innerHeight,
      });
      swinging ||= requestAnimationFrame(swing);
    },
    { passive: true },
  );
}
addEventListener("resize", () =>
  document.querySelectorAll(".scale").forEach((each) => {
    marks.clear();
    settle(each);
  }),
);
addEventListener("resize", shed);
new ResizeObserver(([{ target }]) =>
  root.style.setProperty("--dock", `${target.offsetHeight}px`),
).observe($(".dock"));
document.fonts.ready.then(() => {
  marks.clear();
  draw();
});
read();
