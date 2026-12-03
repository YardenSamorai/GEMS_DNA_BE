// Photo Station: office staff photograph stones and jewelry at a fixed setup
// (phone on a stand over the lit lightbox, the item on its marks) and each
// shot goes straight into DNA: it is added to the item's gallery (see
// utils/dnaPhotos.js). Nothing is cleaned or redrawn; the setup makes the
// photo. The server only turns it upright and crops it to the display box (or
// the centre square when there is no box), keeping the uncropped shot too.
//
//   GET  /api/photo-station/status              what is configured
//   GET  /api/photo-station/queue               stones still needing a photo, most valuable first
//   GET  /api/photo-station/search?q=           stone SKUs and jewelry model numbers matching what is typed
//   GET  /api/photo-station/mine                the caller's recent shots
//   GET  /api/photo-station/stone/:sku          one stone or jewelry item, for a scanned barcode
//   POST /api/photo-station/captures            upload a shot; it is saved in DNA (multipart: photo, sku)
//   POST /api/photo-station/client-errors       an upload the browser saw fail without a reply
//   GET  /api/photo-station/captures            recent shots (manager)
//   POST /api/photo-station/captures/:id/remove take a shot out of DNA (its photographer, or a manager)
//
// Capture lifecycle: approved -> removed
// Rows from before the station saved straight to DNA can also be pending,
// rejected, replaced, failed or uploaded (sent to Barak); they are history.

const multer = require('multer');
const sharp = require('sharp');
const { applyDnaPhotos } = require('../../utils/dnaPhotos');
const { findBox } = require('../../utils/boxCrop');

// The server is a small container. libvips starts a thread per core it can
// see, which in a container is the host's, and each thread keeps its own
// buffers; on a fraction of a CPU one thread is as fast. Its operation cache
// only helps when the same image is processed again, which never happens.
sharp.concurrency(1);
sharp.cache(false);

// Saved photos are at most this many pixels on their long side.
const PHOTO_SIDE = 2400;

const DEFAULT_BRANCH = 'Israel';
const DEFAULT_CATEGORY = 'emerald';

const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 25 * 1024 * 1024 } });

// The shot as taken, upright, and the photo DNA shows: the display box alone
// when there is one (utils/boxCrop.js), else the centre square, where the
// marks on the lightbox put the item.
async function shotPhotos(buffer) {
  const upright = () =>
    sharp(buffer, { failOn: 'none' }).rotate().resize(PHOTO_SIDE, PHOTO_SIDE, { fit: 'inside', withoutEnlargement: true });
  const original = await upright().jpeg({ quality: 90, mozjpeg: true }).toBuffer();
  const meta = await sharp(original).metadata();
  const side = Math.min(meta.width, meta.height);
  const area = (await findBox(original)) || {
    left: Math.floor((meta.width - side) / 2),
    top: Math.floor((meta.height - side) / 2),
    width: side,
    height: side,
  };
  const photo = await upright().extract(area).jpeg({ quality: 90, mozjpeg: true }).toBuffer();
  return { original, photo };
}

// Same rule as the frontend's usableMediaUrl: the feed sometimes carries a
// bare folder URL, which is not a photo.
const usableUrl = (u) => {
  const s = typeof u === 'string' ? u.trim() : '';
  return !!s && !!s.split('?')[0].split('/').pop();
};
const hasPhoto = (row) =>
  usableUrl(row.image) || String(row.additional_pictures || '').split(';').some(usableUrl);
const jewelryHasPhoto = (row) => String(row.all_pictures_link || '').split(';').some(usableUrl);

const canShoot = (ctx) =>
  !!ctx && !ctx.isStoreUser && (ctx.isOwner || ctx.role === 'manager' ||
    (ctx.permissions?.sections || []).includes('photos'));
const canReview = (ctx) => !!ctx && !ctx.isStoreUser && (ctx.isOwner || ctx.role === 'manager');

// The inventory's location tiers (locationViewFor in server.js): the station
// must not show a shooter more of where a stone is than the inventory would.
const locationAccess = (ctx) => {
  const view = ctx?.isAuthenticated ? ctx.permissions?.locationView || 'hidden' : 'hidden';
  const exact = view === 'full';
  const holder = exact || view === 'memo_branch';
  return { exact, holder, branch: holder || view === 'branch_only', status: view !== 'hidden' };
};
const withAccess = (summary, access) => ({
  ...summary,
  branch: access.branch ? summary.branch ?? null : null,
  location: access.exact ? summary.location ?? null : null,
  box: access.exact ? summary.box ?? null : null,
  holder: access.holder ? summary.holder ?? null : null,
  onMemo: access.status ? summary.onMemo : false,
});

const stoneSummary = (row, onMemo) => ({
  sku: row.sku,
  itemType: 'stone',
  shape: row.shape || null,
  weightCt: row.weight != null ? Number(row.weight) : null,
  category: row.category || null,
  color: row.color || null,
  groupingType: row.grouping_type || null,
  stones: row.stones != null ? Number(row.stones) : null,
  branch: row.branch || null,
  location: row.location || null,
  box: row.box || null,
  holder: row.holder || null,
  onMemo,
  hasPhoto: hasPhoto(row),
});

// A jewelry item goes by its model number, which is what a capture's sku holds.
const jewelrySummary = (row, onMemo) => ({
  sku: row.model_number,
  itemType: 'jewelry',
  title: row.title || null,
  stockNumber: row.stock_number || null,
  category: row.jewelry_type || row.category || null,
  metal: row.metal_type || null,
  weightCt: row.total_carat != null ? Number(row.total_carat) : null,
  location: row.location || null,
  onMemo,
  hasPhoto: jewelryHasPhoto(row),
});

const STONE_COLS = `sku, shape, weight, category, color, grouping_type, stones, branch, location, box, holder,
                    image, additional_pictures`;
const JEWELRY_COLS = `model_number, stock_number, title, jewelry_type, category, metal_type, total_carat,
                      location, all_pictures_link`;

// Queue tabs. Lots without a grouping type are parcels in practice.
const KINDS = { single: 'Single', pair: 'Pair', set: 'Set', parcel: 'Parcel' };
const kindOf = (row) => {
  const g = String(row.grouping_type || '').toLowerCase();
  return KINDS[g] ? g : 'parcel';
};

// Generic bulk lots ("LOT PS", "LOT EC-2") hold hundreds of carats in the
// factory; they are not what a photographer at the office should start with.
const isBulkLot = (sku) => /^LOT\b/i.test(String(sku || ''));

const countBy = (rows, key) => {
  const out = {};
  for (const r of rows) {
    const k = key(r);
    out[k] = (out[k] || 0) + 1;
  }
  return out;
};

const captureOut = (c) => ({
  id: c.id,
  sku: c.sku,
  itemType: c.item_type || 'stone',
  status: c.status,
  imageUrl: c.dna_image_url || c.clean_url,
  capturedBy: c.captured_by_name,
  capturedAt: c.captured_at,
  removedBy: c.status === 'removed' ? c.reviewed_by_name : null,
  removedAt: c.status === 'removed' ? c.reviewed_at : null,
});

module.exports = function registerPhotoStation(app, { pool, requireAuth, resolveTeamContext, computeOnMemo, blobPut, limiter }) {
  (async () => {
    try {
      await pool.query(`
        CREATE TABLE IF NOT EXISTS stone_photo_captures (
          id SERIAL PRIMARY KEY,
          sku TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          original_url TEXT,
          clean_url TEXT,
          cutout_url TEXT,
          cutout_error TEXT,
          chosen_variant TEXT,
          quality JSONB,
          captured_by TEXT,
          captured_by_name TEXT,
          captured_at TIMESTAMP DEFAULT NOW(),
          reviewed_by TEXT,
          reviewed_by_name TEXT,
          reviewed_at TIMESTAMP,
          reject_reason TEXT,
          ftp_filename TEXT,
          uploaded_at TIMESTAMP,
          upload_error TEXT
        )
      `);
      await pool.query(`CREATE INDEX IF NOT EXISTS idx_stone_photo_captures_sku ON stone_photo_captures(sku)`);
      await pool.query(`CREATE INDEX IF NOT EXISTS idx_stone_photo_captures_status ON stone_photo_captures(status)`);
      await pool.query(`
        ALTER TABLE stone_photo_captures
          ADD COLUMN IF NOT EXISTS ai_url TEXT,
          ADD COLUMN IF NOT EXISTS ai_status TEXT,
          ADD COLUMN IF NOT EXISTS ai_error TEXT
      `);
      await pool.query(`
        ALTER TABLE stone_photo_captures
          ADD COLUMN IF NOT EXISTS item_type TEXT NOT NULL DEFAULT 'stone',
          ADD COLUMN IF NOT EXISTS dna_image_url TEXT,
          ADD COLUMN IF NOT EXISTS saved_at TIMESTAMP,
          ADD COLUMN IF NOT EXISTS barak_status TEXT
      `);
      await pool.query(`
        CREATE TABLE IF NOT EXISTS photo_station_client_errors (
          id SERIAL PRIMARY KEY,
          at TIMESTAMP DEFAULT NOW(),
          sku TEXT,
          kind TEXT,
          message TEXT,
          elapsed_ms INTEGER,
          bytes INTEGER,
          recovered BOOLEAN,
          server_uptime_sec INTEGER,
          user_agent TEXT,
          user_id TEXT,
          user_name TEXT
        )
      `);
      console.log('stone_photo_captures ready');
    } catch (err) {
      console.error('stone_photo_captures table creation error:', err);
    }
  })();

  const guard = (check) => async (req, res, next) => {
    try {
      const ctx = await resolveTeamContext(req);
      if (!check(ctx)) return res.status(403).json({ error: 'Not allowed' });
      req.teamCtx = ctx;
      return next();
    } catch (e) {
      return res.status(500).json({ error: 'Authorization check failed' });
    }
  };
  const shooter = [requireAuth, guard(canShoot)];
  const reviewer = [requireAuth, guard(canReview)];

  const putBlob = async (sku, kind, buffer) => {
    const safe = String(sku).replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 60);
    const blob = await blobPut(`stone-photos/${safe}/${Date.now()}_${kind}.jpg`, buffer, {
      access: 'public',
      contentType: 'image/jpeg',
      addRandomSuffix: true,
    });
    return blob.url;
  };

  // A scanned or typed code: a stone SKU first, else a jewelry model number
  // or stock number.
  const findItem = async (code) => {
    const stone = await pool.query(`SELECT ${STONE_COLS} FROM soap_stones WHERE UPPER(sku) = UPPER($1) LIMIT 1`, [code]);
    if (stone.rows.length) return { itemType: 'stone', sku: stone.rows[0].sku, row: stone.rows[0] };
    const piece = await pool.query(
      `SELECT ${JEWELRY_COLS} FROM jewelry_products
        WHERE UPPER(model_number) = UPPER($1) OR UPPER(stock_number) = UPPER($1)
        ORDER BY (UPPER(model_number) = UPPER($1)) DESC LIMIT 1`,
      [code]
    );
    if (piece.rows.length) return { itemType: 'jewelry', sku: piece.rows[0].model_number, row: piece.rows[0] };
    return null;
  };
  const summaryOf = (item) =>
    (item.itemType === 'jewelry' ? jewelrySummary : stoneSummary)(item.row, computeOnMemo(item.row.location));

  const attachToItem = async (capture) => {
    try {
      await applyDnaPhotos(pool, capture.item_type, capture.sku);
    } catch (e) {
      // The capture is saved either way; the next sync attaches it.
      console.error('photo-station attach error:', e.message);
    }
  };

  app.get('/api/photo-station/status', ...shooter, async (req, res) => {
    res.json({
      canReview: canReview(req.teamCtx),
      storage: !!(blobPut && process.env.BLOB_READ_WRITE_TOKEN),
    });
  });

  app.get('/api/photo-station/queue', ...shooter, async (req, res) => {
    try {
      const branch = String(req.query.branch || DEFAULT_BRANCH).trim();
      const category = String(req.query.category || DEFAULT_CATEGORY).trim().toLowerCase();
      const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 30));
      const kind = String(req.query.kind || 'all').toLowerCase();
      const access = locationAccess(req.teamCtx);
      const location = access.exact ? String(req.query.location || 'all').trim() : 'all';
      const { rows } = await pool.query(
        `SELECT s.sku, s.shape, s.weight, s.category, s.color, s.grouping_type, s.stones,
                s.branch, s.location, s.box, s.holder, s.total_price, s.image, s.additional_pictures,
                EXISTS (
                  SELECT 1 FROM stone_photo_captures c
                   WHERE c.sku = s.sku AND c.item_type = 'stone'
                     AND c.status IN ('approved', 'uploaded')) AS shot
           FROM soap_stones s
          WHERE s.sku IS NOT NULL
            AND ($1 = '' OR s.branch = $1)
            AND ($2 = '' OR LOWER(s.category) LIKE '%' || $2 || '%')`,
        [branch === 'all' ? '' : branch, category === 'all' ? '' : category]
      );
      // A stone shot here counts as photographed even before its gallery
      // shows it (the attach runs again after every sync).
      const photographed = rows.filter((r) => hasPhoto(r) || r.shot).length;
      const unphotographed = rows.filter((r) => !hasPhoto(r) && !r.shot);
      const onMemo = unphotographed.filter((r) => computeOnMemo(r.location)).length;
      const waiting = unphotographed
        .filter((r) => !computeOnMemo(r.location))
        .sort((a, b) => isBulkLot(a.sku) - isBulkLot(b.sku) || (Number(b.total_price) || 0) - (Number(a.total_price) || 0));
      // Each filter's counts are taken with the other filter applied, so the
      // numbers on the chips are what tapping them would show.
      const atLocation = location === 'all' ? waiting : waiting.filter((r) => (r.location || '') === location);
      const ofKind = kind === 'all' ? waiting : waiting.filter((r) => kindOf(r) === kind);
      const shown = atLocation.filter((r) => kind === 'all' || kindOf(r) === kind);
      const mine = await pool.query(
        `SELECT COUNT(*) FILTER (WHERE captured_at >= date_trunc('day', NOW()))::int AS today,
                COUNT(*) FILTER (WHERE captured_at >= date_trunc('week', NOW()))::int AS week
           FROM stone_photo_captures
          WHERE captured_by = $1 AND status = 'approved'`,
        [req.teamCtx.actorUserId]
      );
      const team = await pool.query(
        `SELECT COALESCE(captured_by_name, '') AS name,
                COUNT(*) FILTER (WHERE captured_at >= date_trunc('day', NOW()))::int AS today,
                COUNT(*)::int AS week
           FROM stone_photo_captures
          WHERE status = 'approved' AND captured_at >= date_trunc('week', NOW())
          GROUP BY 1 ORDER BY week DESC, name LIMIT 8`
      );
      const recent = await pool.query(
        `SELECT * FROM stone_photo_captures WHERE status = 'approved' ORDER BY captured_at DESC LIMIT 8`
      );
      res.json({
        remaining: waiting.length,
        matching: shown.length,
        // Every stone in scope: has a photo, waits here, or is out on memo
        // and can't be shot right now.
        progress: { total: rows.length, photographed, waiting: waiting.length, onMemo },
        team: team.rows,
        recent: recent.rows.map(captureOut),
        mineToday: mine.rows[0]?.today || 0,
        mineWeek: mine.rows[0]?.week || 0,
        kinds: { all: atLocation.length, ...countBy(atLocation, kindOf) },
        locations: access.exact
          ? Object.entries(countBy(ofKind, (r) => r.location || ''))
            .filter(([name]) => name)
            .sort((a, b) => b[1] - a[1])
            .map(([name, n]) => ({ name, n }))
          : [],
        items: shown.slice(0, limit).map((r, i) => ({ rank: i + 1, ...withAccess(stoneSummary(r, false), access) })),
      });
    } catch (e) {
      console.error('photo-station queue error:', e);
      res.status(500).json({ error: e.message });
    }
  });

  app.get('/api/photo-station/search', ...shooter, async (req, res) => {
    try {
      const q = String(req.query.q || '').trim();
      if (!q) return res.json({ items: [] });
      const compact = q.toUpperCase().replace(/[^A-Z0-9]/g, '');
      const params = [q, compact, q.replace(/[\\%_]/g, '\\$&')];
      const match = (col) => `(${col} ILIKE '%' || $3 || '%'
             OR ($2 <> '' AND regexp_replace(UPPER(${col}), '[^A-Z0-9]', '', 'g') LIKE '%' || $2 || '%'))`;
      const order = (col) => `(UPPER(${col}) = UPPER($1)) DESC,
                   ($2 <> '' AND regexp_replace(UPPER(${col}), '[^A-Z0-9]', '', 'g') LIKE $2 || '%') DESC,
                   LENGTH(${col}), ${col}`;
      const [stones, jewelry] = await Promise.all([
        pool.query(`SELECT ${STONE_COLS} FROM soap_stones WHERE ${match('sku')} ORDER BY ${order('sku')} LIMIT 8`, params),
        pool.query(
          `SELECT ${JEWELRY_COLS} FROM jewelry_products
            WHERE ${match('model_number')} OR UPPER(stock_number) = UPPER($1)
            ORDER BY ${order('model_number')} LIMIT 8`,
          params
        ),
      ]);
      const exact = (s) => s.sku.toUpperCase() === q.toUpperCase() || (s.stockNumber || '').toUpperCase() === q.toUpperCase();
      const access = locationAccess(req.teamCtx);
      const items = [
        ...stones.rows.map((r) => stoneSummary(r, computeOnMemo(r.location))),
        ...jewelry.rows.map((r) => jewelrySummary(r, computeOnMemo(r.location))),
      ].map((s) => withAccess(s, access));
      res.json({ items: [...items.filter(exact), ...items.filter((s) => !exact(s))].slice(0, 8) });
    } catch (e) {
      console.error('photo-station search error:', e);
      res.status(500).json({ error: e.message });
    }
  });

  app.get('/api/photo-station/mine', ...shooter, async (req, res) => {
    try {
      const limit = Math.min(50, Math.max(1, parseInt(req.query.limit, 10) || 12));
      const { rows } = await pool.query(
        `SELECT * FROM stone_photo_captures
          WHERE captured_by = $1 AND status = 'approved'
          ORDER BY captured_at DESC LIMIT $2`,
        [req.teamCtx.actorUserId, limit]
      );
      res.json({ items: rows.map(captureOut) });
    } catch (e) {
      console.error('photo-station mine error:', e);
      res.status(500).json({ error: e.message });
    }
  });

  app.get('/api/photo-station/stone/:sku', ...shooter, async (req, res) => {
    try {
      const item = await findItem(String(req.params.sku || '').trim());
      if (!item) return res.status(404).json({ error: 'Item not found' });
      const shots = await pool.query(
        `SELECT * FROM stone_photo_captures
          WHERE sku = $1 AND item_type = $2 AND status = 'approved'
          ORDER BY captured_at, id`,
        [item.sku, item.itemType]
      );
      res.json({ ...withAccess(summaryOf(item), locationAccess(req.teamCtx)), shots: shots.rows.map(captureOut) });
    } catch (e) {
      console.error('photo-station stone error:', e);
      res.status(500).json({ error: e.message });
    }
  });

  app.post('/api/photo-station/captures', limiter, ...shooter, upload.single('photo'), async (req, res) => {
    try {
      if (!blobPut || !process.env.BLOB_READ_WRITE_TOKEN) {
        return res.status(503).json({ error: 'Photo storage (BLOB_READ_WRITE_TOKEN) is not configured' });
      }
      if (!req.file) return res.status(400).json({ error: 'No photo uploaded' });
      const item = await findItem(String(req.body?.sku || '').trim());
      if (!item) return res.status(404).json({ error: 'Item not found' });

      let shot;
      try {
        shot = await shotPhotos(req.file.buffer);
      } catch (e) {
        return res.status(422).json({ error: 'The file is not a photo that can be read' });
      }
      const [originalUrl, url] = await Promise.all([
        putBlob(item.sku, 'original', shot.original),
        putBlob(item.sku, 'photo', shot.photo),
      ]);
      const ctx = req.teamCtx;
      const { rows } = await pool.query(
        `INSERT INTO stone_photo_captures
           (sku, item_type, status, original_url, clean_url, dna_image_url, chosen_variant, saved_at, captured_by, captured_by_name)
         VALUES ($1, $2, 'approved', $3, $4, $4, 'clean', NOW(), $5, $6)
         RETURNING *`,
        [item.sku, item.itemType, originalUrl, url, ctx.actorUserId, ctx.memberName || ctx.actorName || null]
      );
      await attachToItem(rows[0]);
      res.json(captureOut(rows[0]));
    } catch (e) {
      console.error('photo-station capture error:', e);
      res.status(500).json({ error: e.message });
    }
  });

  // An upload the browser saw fail without a reply (connection dropped). The
  // server's own uptime at report time tells whether it restarted meanwhile.
  app.post('/api/photo-station/client-errors', ...shooter, async (req, res) => {
    const b = req.body || {};
    const int = (v) => (Number.isFinite(Number(v)) ? Math.round(Number(v)) : null);
    const ctx = req.teamCtx;
    try {
      await pool.query(
        `INSERT INTO photo_station_client_errors
           (sku, kind, message, elapsed_ms, bytes, recovered, server_uptime_sec, user_agent, user_id, user_name)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
        [
          String(b.sku || '').slice(0, 80) || null,
          String(b.kind || '').slice(0, 40) || null,
          String(b.message || '').slice(0, 300) || null,
          int(b.elapsedMs),
          int(b.bytes),
          typeof b.recovered === 'boolean' ? b.recovered : null,
          Math.round(process.uptime()),
          String(req.headers['user-agent'] || '').slice(0, 300) || null,
          ctx.actorUserId,
          ctx.memberName || ctx.actorName || null,
        ]
      );
      res.json({ ok: true });
    } catch (e) {
      console.error('photo-station client error log:', e.message);
      res.status(500).json({ error: e.message });
    }
  });

  app.get('/api/photo-station/captures', ...reviewer, async (req, res) => {
    try {
      // One status, or several separated by commas.
      const statuses = String(req.query.status || 'approved').split(',').map((s) => s.trim()).filter(Boolean);
      const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 60));
      const { rows } = await pool.query(
        `SELECT c.*, s.shape, s.weight, s.category, s.color, s.grouping_type, s.stones, s.location,
                j.title AS j_title, j.jewelry_type AS j_type, j.category AS j_category,
                j.metal_type AS j_metal, j.total_carat AS j_carat, j.location AS j_location
           FROM stone_photo_captures c
           LEFT JOIN soap_stones s ON c.item_type = 'stone' AND s.sku = c.sku
           LEFT JOIN jewelry_products j ON c.item_type = 'jewelry' AND j.model_number = c.sku
          WHERE c.status = ANY($1)
          ORDER BY COALESCE(${statuses.includes('removed') ? 'c.reviewed_at, ' : ''}c.captured_at) DESC
          LIMIT $2`,
        [statuses, limit]
      );
      const { exact } = locationAccess(req.teamCtx);
      res.json({
        items: rows.map((r) => ({
          ...captureOut(r),
          stone: r.item_type === 'jewelry'
            ? {
              title: r.j_title || null,
              category: r.j_type || r.j_category || null,
              metal: r.j_metal || null,
              weightCt: r.j_carat != null ? Number(r.j_carat) : null,
              location: exact ? r.j_location || null : null,
            }
            : {
              shape: r.shape || null,
              weightCt: r.weight != null ? Number(r.weight) : null,
              category: r.category || null,
              color: r.color || null,
              groupingType: r.grouping_type || null,
              stones: r.stones != null ? Number(r.stones) : null,
              location: exact ? r.location || null : null,
            },
        })),
      });
    } catch (e) {
      console.error('photo-station list error:', e);
      res.status(500).json({ error: e.message });
    }
  });

  // Takes a shot out of the item's DNA gallery. The photographer can undo
  // their own; a manager can remove anyone's. The row stays, as history.
  app.post('/api/photo-station/captures/:id/remove', ...shooter, async (req, res) => {
    try {
      const id = parseInt(req.params.id, 10);
      const ctx = req.teamCtx;
      const { rows } = await pool.query(
        `UPDATE stone_photo_captures
            SET status = 'removed', reviewed_by = $2, reviewed_by_name = $3, reviewed_at = NOW()
          WHERE id = $1 AND status = 'approved' AND (captured_by = $2 OR $4)
          RETURNING *`,
        [id, ctx.actorUserId, ctx.memberName || ctx.actorName || null, canReview(ctx)]
      );
      if (!rows.length) {
        const current = await pool.query(`SELECT status FROM stone_photo_captures WHERE id = $1`, [id]);
        if (!current.rows.length) return res.status(404).json({ error: 'Photo not found' });
        if (current.rows[0].status !== 'approved') return res.status(409).json({ error: 'This photo is not in DNA' });
        return res.status(403).json({ error: 'Only a manager can remove a photo someone else took' });
      }
      await attachToItem(rows[0]);
      res.json(captureOut(rows[0]));
    } catch (e) {
      console.error('photo-station remove error:', e);
      res.status(500).json({ error: e.message });
    }
  });
};
