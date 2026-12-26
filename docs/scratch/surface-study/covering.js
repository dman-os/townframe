// The finish of a body, worked out for every pixel and never repeated: the pebbled covering of a
// camera, or the fine matte grain of a painted casting. The shape is made once for each size. Only
// the light on it is worked out again when the light moves, so that is cheap.
const everywhere = `#version 300 es
void main() { gl_Position = vec4(vec2((gl_VertexID << 1) & 2, gl_VertexID & 2) * 2.0 - 1.0, 0, 1); }`;

const shape = `#version 300 es
precision highp float; precision highp int;
uniform float density; uniform float tall; uniform bool pebbled;
out vec4 made;
vec2 chance(ivec2 cell) {
  uvec2 v = uvec2(cell + 32768) * 1664525u + 1013904223u;
  v.x += v.y * 1664525u; v.y += v.x * 1664525u; v ^= v >> 16u;
  v.x += v.y * 1664525u; v.y += v.x * 1664525u; v ^= v >> 16u;
  return vec2(v & 0xffffu) / 65535.0;
}
float drift(vec2 p) {
  ivec2 i = ivec2(floor(p)); vec2 f = fract(p); f = f * f * (3.0 - 2.0 * f);
  return mix(mix(chance(i).x, chance(i + ivec2(1, 0)).x, f.x), mix(chance(i + ivec2(0, 1)).x, chance(i + 1).x, f.x), f.y);
}
// A pebble: round on top, and falling to a crease halfway to its neighbours.
float pebble(vec2 p) {
  ivec2 i = ivec2(floor(p)); vec2 f = fract(p); float near = 9.0, next = 9.0;
  for (int y = -1; y <= 1; y++) for (int x = -1; x <= 1; x++) {
    vec2 to = vec2(x, y) + 0.05 + 0.9 * chance(i + ivec2(x, y)) - f;
    float d = dot(to, to);
    if (d < near) { next = near; near = d; } else next = min(next, d);
  }
  near = sqrt(near); next = sqrt(next);
  float rim = smoothstep(-0.04, 0.4, next - near);
  return (1.0 - (1.0 - rim) * (1.0 - rim)) * (1.0 - 0.6 * near * near);
}
float surface(vec2 p) {
  if (!pebbled) return 0.5 * drift(p * 0.9) + 0.35 * drift(p * 0.47 + 31.0);
  // Hide stretches: the pebbles lean one way here and another there, and differ in size.
  p += 7.0 * (vec2(drift(p / 19.0), drift(p / 19.0 + 57.0)) - 0.5);
  float broad = drift(p / 47.0 + 11.0);
  // Off the square, so that no row of them lines up with an edge of the window.
  p = mat2(0.83, 0.56, -0.56, 0.83) * p;
  return pebble(p / vec2(10.4, 8.8)) * (0.75 + 0.45 * broad) + 0.2 * pebble(p / 5.6 + 90.0) + 0.05 * drift(p * 0.8);
}
void main() {
  vec2 p = vec2(gl_FragCoord.x, tall - gl_FragCoord.y) / density;
  float e = 0.6, here = surface(p);
  vec2 slope = vec2(surface(p + vec2(e, 0)) - here, surface(p + vec2(0, e)) - here) / e;
  vec3 normal = normalize(vec3(-slope * (pebbled ? 2.9 : 0.22), 1));
  made = vec4(normal.xy * 0.5 + 0.5, clamp(here / 1.5, 0.0, 1.0), 1);
}`;

const lighting = `#version 300 es
precision highp float;
uniform sampler2D made; uniform float density; uniform float tall; uniform bool pebbled; uniform vec2 lamp; uniform vec3 paint; uniform float reach;
out vec4 seen;
void main() {
  vec4 at = texelFetch(made, ivec2(gl_FragCoord.xy), 0);
  vec3 n = vec3(at.xy * 2.0 - 1.0, 0); n.z = sqrt(max(0.0, 1.0 - dot(n.xy, n.xy)));
  vec2 p = vec2(gl_FragCoord.x, tall - gl_FragCoord.y) / density;
  vec3 to = vec3(lamp - p, 0.55 * reach);
  float far = length(to), fall = 1.0 / (1.0 + pow(far / reach, 2.6));
  vec3 l = to / far;
  // The room behind the lamp: a high window, the same everywhere.
  vec3 window = normalize(vec3(-0.45, -0.75, 0.62));
  vec3 light = paint;
  if (pebbled) {
    float crease = smoothstep(0.05, 0.55, at.z);
    light *= (0.35 + 1.6 * fall * max(0.0, dot(n, l)) + 0.55 * max(0.0, dot(n, window))) * mix(0.18, 1.0, crease);
    light += crease * (0.2 * fall * pow(max(0.0, dot(n, normalize(l + vec3(0, 0, 1)))), 30.0)
           + 0.035 * pow(max(0.0, dot(n, normalize(window + vec3(0, 0, 1)))), 26.0));
  } else {
    light *= 0.62 + 0.75 * fall * max(0.0, dot(n, l)) + 0.42 * max(0.0, dot(n, window));
  }
  vec3 shown = mix(12.92 * light, 1.055 * pow(light, vec3(1.0 / 2.4)) - 0.055, step(0.0031308, light));
  // Less than one step of brightness, so that a slow fall of light has no bands in it.
  float speck = fract(52.9829189 * fract(dot(gl_FragCoord.xy, vec2(0.06711056, 0.00583715)))) - 0.5;
  seen = vec4(shown + speck / 255.0, 1);
}`;

const canvas = document.createElement("canvas");
canvas.className = "covering";
canvas.setAttribute("aria-hidden", "true");
// Without WebGL the body keeps the plain colour it has in the stylesheet.
const gl = canvas.getContext("webgl2", { alpha: false, antialias: false });
let shaping, lit, target;
let finish = { pebbled: true, paint: [0.004, 0.004, 0.004] };
let made = "";
let last = [0, 0];

function program(fragment) {
  const linked = gl.createProgram();
  for (const [type, source] of [
    [gl.VERTEX_SHADER, everywhere],
    [gl.FRAGMENT_SHADER, fragment],
  ]) {
    const shader = gl.createShader(type);
    gl.shaderSource(shader, source);
    gl.compileShader(shader);
    if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS))
      throw new Error(gl.getShaderInfoLog(shader));
    gl.attachShader(linked, shader);
  }
  gl.linkProgram(linked);
  if (!gl.getProgramParameter(linked, gl.LINK_STATUS))
    throw new Error(gl.getProgramInfoLog(linked));
  return { linked, at: (name) => gl.getUniformLocation(linked, name) };
}

function make() {
  // Two samples to a pixel at least: the bright side of a pebble is thinner than one pixel.
  const density = 2;
  const width = Math.round(canvas.clientWidth * density);
  const height = Math.round(canvas.clientHeight * density);
  const wanted = [width, height, density, finish.pebbled].join();
  if (!width || !height || wanted === made) return;
  made = wanted;
  Object.assign(canvas, { width, height });
  gl.viewport(0, 0, width, height);
  gl.bindTexture(gl.TEXTURE_2D, target.texture);
  gl.texImage2D(
    gl.TEXTURE_2D,
    0,
    gl.RGBA8,
    width,
    height,
    0,
    gl.RGBA,
    gl.UNSIGNED_BYTE,
    null,
  );
  gl.bindFramebuffer(gl.FRAMEBUFFER, target.frame);
  gl.useProgram(shaping.linked);
  gl.uniform1f(shaping.at("density"), density);
  gl.uniform1f(shaping.at("tall"), height);
  gl.uniform1i(shaping.at("pebbled"), finish.pebbled);
  gl.drawArrays(gl.TRIANGLES, 0, 3);
  gl.bindFramebuffer(gl.FRAMEBUFFER, null);
}

// Put the light at a point of the window.
export function shine(x, y) {
  last = [x, y];
  if (!gl || !canvas.isConnected) return;
  make();
  if (!made) return;
  const box = canvas.getBoundingClientRect();
  gl.useProgram(lit.linked);
  gl.uniform1f(lit.at("density"), canvas.width / box.width);
  gl.uniform1f(lit.at("tall"), canvas.height);
  gl.uniform1i(lit.at("pebbled"), finish.pebbled);
  gl.uniform2f(lit.at("lamp"), x - box.left, y - box.top);
  gl.uniform1f(
    lit.at("reach"),
    Math.max(300, Math.hypot(innerWidth, innerHeight) * 0.3),
  );
  gl.uniform3f(lit.at("paint"), ...finish.paint);
  gl.drawArrays(gl.TRIANGLES, 0, 3);
}

// Cover `host`, or nothing. There is one covering, which moves to wherever it is wanted.
export function cover(host, { pebbled, colour } = {}) {
  if (!gl) return;
  if (!host) return canvas.remove();
  const linear = (c) =>
    c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
  finish = {
    pebbled,
    paint: colour.match(/\w\w/g).map((c) => linear(parseInt(c, 16) / 255)),
  };
  if (canvas.parentElement !== host) host.prepend(canvas);
  shine(...last);
}

if (gl) {
  shaping = program(shape);
  lit = program(lighting);
  target = { texture: gl.createTexture(), frame: gl.createFramebuffer() };
  gl.bindTexture(gl.TEXTURE_2D, target.texture);
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
  gl.bindFramebuffer(gl.FRAMEBUFFER, target.frame);
  gl.framebufferTexture2D(
    gl.FRAMEBUFFER,
    gl.COLOR_ATTACHMENT0,
    gl.TEXTURE_2D,
    target.texture,
    0,
  );
  gl.bindFramebuffer(gl.FRAMEBUFFER, null);
  new ResizeObserver(() => shine(...last)).observe(canvas);
}
