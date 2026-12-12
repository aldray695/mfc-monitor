const mysql = require('mysql2/promise');

module.exports = async function handler(req, res) {
  if (req.method !== 'GET') {
    return res.status(405).json({
      success: false,
      message: 'Method not allowed'
    });
  }

  res.setHeader('Cache-Control', 'no-store, max-age=0');
  res.setHeader('Pragma', 'no-cache');

  const requiredEnv = [
    'DB_HOST',
    'DB_USER',
    'DB_PASSWORD',
    'DB_NAME'
  ];

  const missingEnv = requiredEnv.filter(
    (key) => !process.env[key]
  );

  if (missingEnv.length) {
    return res.status(503).json({
      success: false,
      status: 'unavailable',
      message: 'Konfigurasi koneksi database belum lengkap',
      missing: missingEnv
    });
  }

  let connection;

  try {
    connection = await mysql.createConnection({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: { rejectUnauthorized: true },
      connectTimeout: 10000
    });

    // Menghitung estimasi ukuran data dan indeks database.
    const [sizeRows] = await connection.execute(
      `SELECT
        COALESCE(
          SUM(
            COALESCE(DATA_LENGTH, 0) +
            COALESCE(INDEX_LENGTH, 0)
          ), 0
        ) AS estimated_bytes,
        COUNT(*) AS table_count
       FROM INFORMATION_SCHEMA.TABLES
       WHERE TABLE_SCHEMA = ?
       AND TABLE_TYPE = 'BASE TABLE'`,
      [process.env.DB_NAME]
    );

    // Menghitung jumlah record histori.
    const [historyRows] = await connection.execute(
      'SELECT COUNT(*) AS total FROM mfc_history'
    );

    const estimatedBytes = Number(
      sizeRows[0]?.estimated_bytes || 0
    );

    const historyCount = Number(
      historyRows[0]?.total || 0
    );

    const tableCount = Number(
      sizeRows[0]?.table_count || 0
    );

    // Membaca batas kapasitas dari Environment Variables.
    const rawLimit = process.env.DB_STORAGE_LIMIT_GB;

    const parsedLimitGiB =
      rawLimit === undefined || rawLimit === ''
        ? NaN
        : Number(rawLimit);

    const hasLimit =
      Number.isFinite(parsedLimitGiB) &&
      parsedLimitGiB > 0;

    const limitBytes = hasLimit
      ? parsedLimitGiB * 1024 * 1024 * 1024
      : null;

    const usagePercent = hasLimit
      ? (estimatedBytes / limitBytes) * 100
      : null;

    // Ambang peringatan.
    const rawWarning = Number(
      process.env.DB_STORAGE_WARNING_PERCENT || 80
    );

    const rawCritical = Number(
      process.env.DB_STORAGE_CRITICAL_PERCENT || 95
    );

    const warningPercent = Number.isFinite(rawWarning)
      ? Math.min(99, Math.max(1, rawWarning))
      : 80;

    const criticalPercent = Number.isFinite(rawCritical)
      ? Math.min(100, Math.max(warningPercent, rawCritical))
      : Math.max(95, warningPercent);

    let status = 'unconfigured';

    if (hasLimit) {
      if (usagePercent >= 100) {
        status = 'full';
      } else if (usagePercent >= criticalPercent) {
        status = 'critical';
      } else if (usagePercent >= warningPercent) {
        status = 'warning';
      } else {
        status = 'normal';
      }
    }

    return res.status(200).json({
      success: true,
      status,

      database: process.env.DB_NAME,
      historyTable: 'mfc_history',

      historyRows: historyCount,
      tableCount,

      estimatedBytes,

      limitGiB: hasLimit
        ? parsedLimitGiB
        : null,

      limitBytes,

      usagePercent: usagePercent === null
        ? null
        : Number(usagePercent.toFixed(2)),

      warningPercent,
      criticalPercent,

      storageMetric:
        'INFORMATION_SCHEMA.TABLES: DATA_LENGTH + INDEX_LENGTH',

      storageMetricIsEstimate: true,

      measuredAt: new Date().toISOString()
    });

  } catch (error) {
    console.error(
      'MFC DATABASE STATUS ERROR:',
      error
    );

    return res.status(503).json({
      success: false,
      status: 'unavailable',
      message:
        'Database tidak dapat diperiksa. Periksa koneksi TiDB Cloud, kuota, dan log Vercel.'
    });

  } finally {
    if (connection) {
      try {
        await connection.end();
      } catch (closeError) {
        console.error(
          'MFC DATABASE STATUS CLOSE ERROR:',
          closeError
        );
      }
    }
  }
};
