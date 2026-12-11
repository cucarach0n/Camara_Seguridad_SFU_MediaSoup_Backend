#!/usr/bin/env node
/**
 * Script idempotente para corregir bbox_json históricos guardados en formato [x1, y1, x2, y2]
 * por versiones previas de colab/worker_postproceso.py, convirtiéndolos al formato estándar [x, y, w, h].
 *
 * Uso (desde backend/):
 *   node scripts/fix-colab-bboxes.js --dry-run    # Solo muestra cuántos registros se corregirían
 *   node scripts/fix-colab-bboxes.js              # Aplica la corrección en MySQL
 */

const path = require('path');
const dotenv = require('dotenv');
const mysql = require('mysql2/promise');

dotenv.config({ path: path.resolve(__dirname, '..', '.env') });

const isDryRun = process.argv.includes('--dry-run');

function convertXyxyBoxes(rawJson, origen) {
  let parsed;
  try {
    parsed = JSON.parse(rawJson);
  } catch {
    return null;
  }
  if (!Array.isArray(parsed) || parsed.length === 0) return null;

  let changed = false;
  const converted = parsed.map((box) => {
    if (!Array.isArray(box) || box.length < 4) return box;
    const x1 = Number(box[0]);
    const y1 = Number(box[1]);
    const x2 = Number(box[2]);
    const y2 = Number(box[3]);
    if ([x1, y1, x2, y2].some((v) => Number.isNaN(v))) return box;

    // En origen='colab_post' todos los registros sin bboxNormalized fueron guardados como [x1, y1, x2, y2].
    // En origen='fusionado' convertimos de forma segura cuando x2 > x1 y y2 > y1 (y especialmente si excede 1.0).
    const looksXyxy =
      origen === 'colab_post'
        ? x2 > x1 && y2 > y1
        : x2 > x1 && y2 > y1 && (x1 + x2 > 1.001 || y1 + y2 > 1.001);

    if (!looksXyxy) return box;

    changed = true;
    return [
      Number(Math.max(0, Math.min(1, x1)).toFixed(4)),
      Number(Math.max(0, Math.min(1, y1)).toFixed(4)),
      Number(Math.max(0, Math.min(1, x2 - x1)).toFixed(4)),
      Number(Math.max(0, Math.min(1, y2 - y1)).toFixed(4)),
    ];
  });

  return changed ? JSON.stringify(converted) : null;
}

function markMetadataNormalized(rawMeta) {
  let obj = {};
  if (rawMeta) {
    try {
      const parsed = JSON.parse(rawMeta);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        obj = parsed;
      }
    } catch {
      obj = {};
    }
  }
  obj.bboxNormalized = true;
  return JSON.stringify(obj);
}

async function main() {
  const conn = await mysql.createConnection({
    host: process.env.DB_HOST || 'localhost',
    port: Number(process.env.DB_PORT || 3306),
    user: process.env.DB_USER || 'root',
    password: process.env.DB_PASS || '',
    database: process.env.DB_NAME || 'SCSSOPORGRAM',
  });

  try {
    const [rows] = await conn.query(
      `SELECT id, origen, bbox_json, metadata_json
       FROM detecciones_ia
       WHERE postproceso_job_id IS NOT NULL
         AND bbox_json IS NOT NULL
         AND TRIM(bbox_json) <> ''
         AND (metadata_json IS NULL OR metadata_json NOT LIKE '%"bboxNormalized":true%')`,
    );

    console.log(`Candidatos encontrados sin marca bboxNormalized: ${rows.length} (modo: ${isDryRun ? 'DRY-RUN' : 'APLICAR'})`);

    let updatedColab = 0;
    let updatedFusionado = 0;
    let skipped = 0;

    for (const row of rows) {
      const nextBboxJson = convertXyxyBoxes(row.bbox_json, row.origen);
      if (!nextBboxJson) {
        skipped++;
        continue;
      }

      const nextMetaJson = markMetadataNormalized(row.metadata_json);
      if (row.origen === 'colab_post') updatedColab++;
      else updatedFusionado++;

      if (!isDryRun) {
        await conn.execute(
          'UPDATE detecciones_ia SET bbox_json = ?, metadata_json = ? WHERE id = ?',
          [nextBboxJson, nextMetaJson, row.id],
        );
      } else if (updatedColab + updatedFusionado <= 5) {
        console.log(`  [Ejemplo #${row.id} (${row.origen})] ${row.bbox_json} -> ${nextBboxJson}`);
      }
    }

    console.log(
      `Resumen: colab_post=${updatedColab}, fusionado=${updatedFusionado}, omitidos=${skipped}` +
        (isDryRun ? ' (sin cambios aplicados en BD)' : ' (actualizados en BD)'),
    );
  } finally {
    await conn.end();
  }
}

main().catch((err) => {
  console.error('Error ejecutando fix-colab-bboxes.js:', err.message);
  process.exit(1);
});
