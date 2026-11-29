// Finds the display box in a Photo Station shot so the saved photo shows the
// box alone, without the stand it leans on or the room behind it.
//
// The box is a clear plastic frame around grey felt. The felt is the largest
// neutral-grey area around the middle of the shot; the stones and the label on
// it are holes inside it. From the felt the crop grows out by the width of the
// frame, and stops early at the stand: cream or black, either way warmer or
// far darker than anything in the box. No box found (jewelry, a loose stone)
// means null.

const sharp = require('sharp');

const SCAN = 400;

const near = (a, b, d) => Math.abs(a - b) < d;

async function findBox(image) {
  const { data, info } = await sharp(image, { failOn: 'none' })
    .resize(SCAN, SCAN, { fit: 'inside' })
    .removeAlpha()
    .raw()
    .toBuffer({ resolveWithObject: true });
  const w = info.width;
  const h = info.height;
  const at = (x, y) => (y * w + x) * 3;
  const lum = (i) => 0.299 * data[i] + 0.587 * data[i + 1] + 0.114 * data[i + 2];
  const neutral = (i) => near(data[i], data[i + 1], 14) && near(data[i + 1], data[i + 2], 16) && data[i] - data[i + 2] < 16;
  const warm = (i) => data[i] - data[i + 2] >= 18 && data[i] >= data[i + 1] && data[i + 1] >= data[i + 2] - 2;

  const middle = [];
  for (let y = Math.round(h * 0.3); y < h * 0.7; y += 2) {
    for (let x = Math.round(w * 0.3); x < w * 0.7; x += 2) {
      const i = at(x, y);
      if (neutral(i)) middle.push(lum(i));
    }
  }
  if (middle.length < 50) return null;
  middle.sort((a, b) => a - b);
  const felt = middle[middle.length >> 1];

  // Lighting falls off towards the edges of the box, hence the wide band.
  const isFelt = new Uint8Array(w * h);
  for (let y = 0; y < h; y++) {
    for (let x = 0; x < w; x++) {
      const i = at(x, y);
      const l = lum(i);
      if (neutral(i) && l > felt * 0.72 && l < felt * 1.25) isFelt[y * w + x] = 1;
    }
  }

  let seed = -1;
  for (let r = 0; r < w / 3 && seed < 0; r++) {
    for (let dy = -r; dy <= r && seed < 0; dy++) {
      for (let dx = -r; dx <= r; dx++) {
        const x = (w >> 1) + dx;
        const y = (h >> 1) + dy;
        if (x >= 0 && y >= 0 && x < w && y < h && isFelt[y * w + x]) {
          seed = y * w + x;
          break;
        }
      }
    }
  }
  if (seed < 0) return null;

  const region = new Uint8Array(w * h);
  const stack = [seed];
  region[seed] = 1;
  while (stack.length) {
    const i = stack.pop();
    const x = i % w;
    const y = (i / w) | 0;
    const next = [x + 1 < w && i + 1, x > 0 && i - 1, y + 1 < h && i + w, y > 0 && i - w];
    for (const j of next) {
      if (j !== false && isFelt[j] && !region[j]) {
        region[j] = 1;
        stack.push(j);
      }
    }
  }

  // Spans rather than counts, so rows crossing the label or stones still
  // count as felt.
  const rowSpan = new Array(h).fill(0);
  const colTop = new Array(w).fill(h);
  const colBottom = new Array(w).fill(-1);
  let area = 0;
  for (let y = 0; y < h; y++) {
    let first = -1;
    let last = -1;
    for (let x = 0; x < w; x++) {
      if (!region[y * w + x]) continue;
      if (first < 0) first = x;
      last = x;
      area++;
      if (y < colTop[x]) colTop[x] = y;
      colBottom[x] = y;
    }
    if (first >= 0) rowSpan[y] = last - first + 1;
  }
  const colSpan = colBottom.map((b, x) => (b >= 0 ? b - colTop[x] + 1 : 0));
  const extent = (spans) => {
    const max = spans.reduce((m, s) => Math.max(m, s), 0);
    let a = 0;
    let b = spans.length - 1;
    while (a < b && spans[a] < max * 0.6) a++;
    while (b > a && spans[b] < max * 0.6) b--;
    return [a, b];
  };
  const [top, bottom] = extent(rowSpan);
  const [left, right] = extent(colSpan);
  const feltWidth = right - left + 1;
  if (feltWidth < w * 0.35 || bottom - top + 1 < h * 0.25 || area < w * h * 0.12) return null;

  const frame = Math.round(feltWidth * 0.055);
  const outside = (i) => warm(i) || lum(i) < felt * 0.5;
  const outsideShare = (horizontal, line, from, to) => {
    let n = 0;
    let out = 0;
    for (let t = from; t <= to; t++) {
      n++;
      if (outside(horizontal ? at(t, line) : at(line, t))) out++;
    }
    return n ? out / n : 0;
  };
  const grow = (start, dir, limit, horizontal, from, to) => {
    let edge = start;
    for (let s = 1; s <= frame; s++) {
      const line = start + dir * s;
      if (line < 0 || line > limit || outsideShare(horizontal, line, from, to) > 0.25) break;
      edge = line;
    }
    return edge;
  };
  const T = grow(top, -1, h - 1, true, left, right);
  const B = grow(bottom, 1, h - 1, true, left, right);
  const L = grow(left, -1, w - 1, false, T, B);
  const R = grow(right, 1, w - 1, false, T, B);

  const meta = await sharp(image, { failOn: 'none' }).metadata();
  const k = meta.width / w;
  const x0 = Math.max(0, Math.round(L * k));
  const y0 = Math.max(0, Math.round(T * k));
  const x1 = Math.min(meta.width, Math.round((R + 1) * k));
  const y1 = Math.min(meta.height, Math.round((B + 1) * k));
  return { left: x0, top: y0, width: x1 - x0, height: y1 - y0 };
}

module.exports = { findBox };
