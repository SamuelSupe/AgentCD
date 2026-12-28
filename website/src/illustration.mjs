// A tile's origin is the centre of the upper face. Projection is 0.54:1.
const slope = 0.54
const repeat = (n, draw) => Array.from({ length: n }, (_, i) => draw(i)).join('')

function tile(x, y, w, h, type = 'shell', radius = 6) {
  const d = w * slope
  const r = radius
  const t = r * slope
  return `<g transform="translate(${x} ${y})" class="${type} tile">
    <path class="left-face" d="M${-w} 0V${h-r}q0 ${r} ${r} ${r+t}L0 ${d+h}l2 -4V0Z"/>
    <path class="right-face" d="M${w} 0V${h-r}q0 ${r} ${-r} ${r+t}L0 ${d+h}V0Z"/>
    <path class="edge" d="M${-w} 0V${h-r}q0 ${r} ${r} ${r+t}L${-r} ${d+h-t}q${r} ${t} ${2*r} 0L${w-r} ${h+t}q${r} ${-t} ${r} ${-r-t}V0M0 ${d-t/2}v${h}"/>
    <path class="lid" d="M${-w+r/2} ${t/2}q${-r} ${-t/2} 0 ${-t}L${-r} ${-d+t}q${r} ${-t} ${2*r} 0L${w-r/2} ${-t/2}q${r} ${t/2} 0 ${t}L${r} ${d-t}q${-r} ${t} ${-2*r} 0Z"/>
  </g>`
}

function vents(x, y, count, direction = -1) {
  return `<g transform="translate(${x} ${y}) skewY(${direction * 28.37})" fill="currentColor">
    ${repeat(count, i => `<rect x="${4.3*i}" width="1.8" height="6" rx=".9"/>`)}
    </g>`
}

function lights(x, y, n = 3) {
  return `<g transform="translate(${x} ${y}) skewY(28.37)">
    ${repeat(n, i => `<rect x="${8*i}" width="4.4" height="4.4" rx="1.5" fill="${i === 0 ? 'var(--brand)' : 'currentColor'}"/>`)}
  </g>`
}

const wheel = `<circle r="22" stroke-width="5"/>
  ${repeat(7, i => `<g transform="rotate(${i * 360 / 7})">
    <path d="M-2-6 -1.4-25h2.8L2-6Z" fill="currentColor" stroke-width=".8"/>
    <path d="M0-21v-11" stroke-width="4.2"/>
  </g>`)}
  <circle r="6.3" stroke-width="4.7"/>`

const chipSymbols = {
  git: `<path d="M-13-13v27m26-27q0 12-12 14t-14 12" />
    <g fill="var(--chip)"><circle cx="-13" cy="-18" r="5.8"/><circle cx="-13" cy="18" r="5.8"/><circle cx="13" cy="-18" r="5.8"/></g>`,
  kubernetes: wheel,
  terminal: '<path d="m-23-15 15 15-15 15M-1 15h21" stroke-width="5.8"/>',
  shield: '<path d="M0-25c8 5 13 6 21 8v14C21 11 13 20 0 26-13 20-21 11-21-3v-14c8-2 13-3 21-8Z"/><path d="m-9 0 6 6 13-14" stroke="var(--brand)" stroke-width="5"/>'
}

function chip(x, y, w, kind) {
  const flipped = kind === 'terminal' || kind === 'git'
  const scale = (w/67).toFixed(2)
  return `<g transform="translate(${x} ${y})">
    <path class="ground" d="M-${w} 40 0 ${40-w*slope} ${w} 40 0 ${40+w*slope}Z"/>
    ${tile(0, 30, w-3, 8, 'base')}
    ${tile(0, 6, w, 23)}
    ${tile(0, 0, w, 6)}
    ${lights(-w+11, 18, 2)}
    ${vents(w-33, 32, 6)}
    <g fill="none" stroke="currentColor" stroke-width="4" transform="scale(${scale}) matrix(.94 ${flipped ? .51 : -.51} ${flipped ? -.94 : .94} .51 0 0)">${chipSymbols[kind]}</g>
    </g>`
}

function block() {
  return `<g transform="translate(362 0)">
    <path class="ground" d="M-150 346 0 266 150 346 0 426Z"/>
    ${tile(0, 312, 140, 30, 'base', 8)}
    ${vents(24, 383, 12)}
    ${lights(-119, 335, 4)}
    ${tile(0, 300, 131, 14, 'stripe')}
    ${tile(0, 274, 146, 25, 'shell', 8)}
    ${vents(-67, 326, 10, 1)}
    ${lights(-129, 291, 3)}
    <path d="M64 330l40-21" stroke="currentColor" stroke-width="4"/>
    <path d="M66 329l14-7.4" stroke="#24e393" stroke-width="2.6"/>
    <path class="gridline" d="M-127 274 0 205 127 274 0 343Z"/>
    ${repeat(4, i => `<g transform="scale(${i%2 ? -1 : 1} ${i < 2 ? 1 : -1}) translate(0 ${i<2 ? 0 : -548})"><path d="m89 287 12 6m-19-2 12 6m-19-2 12 6m-19-2 12 6" class="gridline"/></g>`)}
    <path d="M-103 273 0 218 103 273 0 328Z" fill="#171717" opacity=".14" filter="url(#blur)"/>
    <g class="core">
      ${tile(0, 141, 102, 111, 'emerald', 4)}
      <path d="M-100 142 0 196 100 142M0 196V305" fill="none" stroke="#66f1b3" stroke-width="1.7"/>
      <path d="M-90 141 0 92.5 90 141 0 189Z" fill="none" stroke="#8af6c9" stroke-width=".95"/>
      <g transform="matrix(1 0.54 0 1 -102 141)">
        <image href="/assets/agentcd.svg" x="15" y="18" width="72" height="72" style="filter:brightness(0) invert(1)"/>
      </g>
      <g transform="skewY(-28.37)">
        <path d="M13 289h76M13 284h39" stroke="#006139" stroke-width="1"/>
        ${repeat(3, i => `<rect x="${16+12*i}" y="210" width="7.5" height="4.5" fill="#ecfff6" rx="1.3"/>`)}
        ${repeat(9, i => `<path stroke="#006139" stroke-width="2.5" d="M${56+4*i} 259v15"/>`)}
      </g>
    </g>
  </g>`
}

function circuit() {
  const paths = [
    'M125 156l24 13 33-18 88 47v34',
    'M559 151l-32 17-27-14-60 32v41',
    'M104 403l75-41v-29l74-40',
    'M603 387l-58-32v-29l-61-33',
    'M237 316l-21 11v44l-47 25v37l-40 21',
    'M484 319l27 14v38l50 27v21l34 18',
    'M286 361l-61 33v52l-46 25',
    'M441 362l37 20v31l42 23',
    'M297 365l-52 28v22l74 40v23',
    'M420 365l36 20v18l-60 33v39',
    'M144 187l56 30v43l49 26',
    'M562 182l-52 28v42l-50 27',
    'M91 186l49 26v51l31 17',
    'M604 135l65 35v49l-39 21',
    'M129 354l-85-46v-38l47-25',
    'M628 340l29-16v-36l-40-22',
    'M243 201v-50l-32-17V86l47-25',
    'M470 191v-58l37-20V66l-27-15'
  ]
  return `<g fill="none" class="traces" marker-end="url(#pin)">
    ${paths.map((d, i) => `<path d="${d}" class="${i < 4 ? 'route' : i < 12 ? 'trace' : 'fine'}"/>`).join('')}
    </g>
    <g fill="none" class="signal">${paths.slice(0,4).map((d,i) => `<path d="${d}" style="animation-delay:-${i*.8}s"/>`).join('')}</g>`
}

export function diagram() {
  return `<svg viewBox="0 0 720 530" xmlns="http://www.w3.org/2000/svg" class="illustration" aria-hidden="true" stroke-linejoin="round" stroke-linecap="round">
    <defs>
      <linearGradient id="face" x2=".9" y2="1"><stop stop-color="#07ca79"/><stop offset="1" stop-color="#009e57"/></linearGradient>
      <linearGradient id="side" x2=".95" y2=".15"><stop stop-color="#007848"/><stop offset="1" stop-color="#00965a"/></linearGradient>
      <linearGradient id="cap" x1=".2" y1=".1" x2=".75" y2="1"><stop stop-color="#4cde98"/><stop offset="1" stop-color="#03ba6c"/></linearGradient>
      <filter id="blur" x="-.5" y="-.5" width="2" height="2"><feGaussianBlur stdDeviation="9"/></filter>
      <marker id="pin" viewBox="0 0 8 8" refX="4" refY="4" markerWidth="7" markerHeight="7">
        <circle cx="4" cy="4" r="2.7" fill="var(--paper)" stroke="var(--trace)" stroke-width="1.4"/>
      </marker>
      <pattern id="mesh" width="84" height="45.36" patternUnits="userSpaceOnUse">
        <path class="gridline" d="M0 0 84 45.36M84 0 0 45.36"/>
      </pattern>
      <radialGradient id="fade"><stop offset=".32" stop-color="white"/><stop offset="1" stop-color="white" stop-opacity="0"/></radialGradient>
      <mask id="grid-mask"><rect width="720" height="530" fill="url(#fade)"/></mask>
    </defs>
    <rect width="720" height="530" fill="url(#mesh)" mask="url(#grid-mask)"/>
    <g class="guide">
      <path d="M51 184 362 16 676 186M35 331 361 507 689 330M361 37v454M48 240l552 298M679 237 154 521M61 304 577 25M673 310 155 30"/>
    </g>
    ${[[60,183],[453,70],[327,453],[613,67],[686,326],[194,71],[80,302],[492,465],[367,30],[248,484],[557,286],[35,261],[637,228]].map(([x,y],i)=>`<path class="cross ${i%3===0 ? 'bright' : ''}" d="M${x-4} ${y}h8m-4-4v8"/>`).join('')}
    ${circuit()}
    ${chip(119, 126, 65, 'terminal')}
    ${chip(597, 124, 64, 'git')}
    ${block()}
    ${chip(110, 345, 73, 'kubernetes')}
    ${chip(601, 341, 67, 'shield')}
    ${[[192,239],[537,247],[243,407],[488,404]].map(([x,y]) => tile(x, y, 10, 10, 'emerald', 1)).join('')}
  </svg>`
}
