const mysql = require('mysql2/promise');
const crypto = require('crypto');

function toWIBDateTime(timestamp) {
  if (timestamp === undefined || timestamp === null || timestamp === '') {
    throw new Error('Timestamp is required');
  }

  let date;
  if (typeof timestamp === 'number' || (typeof timestamp === 'string' && /^\d+(\.\d+)?$/.test(timestamp.trim()))) {
    const numericTimestamp = Number(timestamp);
    if (!Number.isFinite(numericTimestamp)) throw new Error('Invalid timestamp');
    date = new Date(numericTimestamp < 1e12 ? numericTimestamp * 1000 : numericTimestamp);
  } else {
    let timeString = String(timestamp).trim();
    // Timestamp tanpa zona waktu dianggap sebagai waktu lokal WIB.
    if (!timeString.endsWith('Z') && !/[+-]\d{2}:?\d{2}$/.test(timeString)) {
      timeString += '+07:00';
    }
    date = new Date(timeString);
  }

  if (Number.isNaN(date.getTime())) throw new Error('Invalid timestamp');

  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Jakarta',
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(date);

  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return `${values.year}-${values.month}-${values.day} ${values.hour}:${values.minute}:${values.second}`;
}

function getFirstValue(item, fields) {
  for (const field of fields) {
    if (item[field] !== undefined && item[field] !== null && item[field] !== '') {
      return item[field];
    }
  }
  return null;
}

function parsePayload(body) {
  let data = body;
  if (Buffer.isBuffer(data)) data = data.toString('utf8');
  if (typeof data === 'string') {
    try {
      data = JSON.parse(data);
    } catch (_) {
      return { error: 'Invalid JSON payload' };
    }
  }
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    return { error: 'Payload must be a JSON object' };
  }
  return { data };
}

function normalizeChannels(channels) {
  if (!Array.isArray(channels) || channels.length !== 4) {
    return { error: 'Payload must contain exactly 4 channels' };
  }

  const byChannel = new Map();
  for (const item of channels) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      return { error: 'Invalid channel object' };
    }

    const channel = Number(item.channel);
    if (!Number.isInteger(channel) || channel < 1 || channel > 4) {
      return { error: 'Channel must be between 1 and 4', channel: item.channel };
    }
    if (byChannel.has(channel)) {
      return { error: 'Duplicate channel', channel };
    }

    const voltageRaw = getFirstValue(item, ['voltage_mV', 'voltage_mv', 'voltage']);
    const currentRaw = getFirstValue(item, ['current_mA', 'current_ma', 'current']);
    const voltage = voltageRaw === null ? NaN : Number(voltageRaw);
    const current = currentRaw === null ? null : Number(currentRaw);

    if (!Number.isFinite(voltage)) {
      return { error: 'Invalid voltage value', channel, received_voltage: voltageRaw };
    }
    if (Math.abs(voltage) > 999999.999999) {
      return { error: 'Voltage value exceeds DECIMAL(12,6) range', channel };
    }
    if (current !== null && !Number.isFinite(current)) {
      return { error: 'Invalid current value', channel, received_current: currentRaw };
    }
    if (current !== null && Math.abs(current) > 999999.999999) {
      return { error: 'Current value exceeds DECIMAL(12,6) range', channel };
    }

    byChannel.set(channel, { voltage, current });
  }

  for (let channel = 1; channel <= 4; channel += 1) {
    if (!byChannel.has(channel)) return { error: `Missing channel ${channel}` };
  }

  return {
    channels: [1, 2, 3, 4].map((channel) => byChannel.get(channel)),
  };
}

function resolveMessageId(data, measuredAt, channels, deviceId) {
  const supplied = data.record_id ?? data.recordId ?? data.message_id;
  if (supplied !== undefined && supplied !== null) {
    const recordId = String(supplied).trim();
    if (!recordId || recordId.length > 64 || !/^[A-Za-z0-9][A-Za-z0-9._:-]*$/.test(recordId)) {
      return { error: 'record_id must be 1-64 characters using letters, numbers, dot, underscore, colon, or hyphen' };
    }
    return { messageId: recordId, idSource: 'device' };
  }

  // Kompatibilitas sementara untuk pengirim lama yang belum menyertakan record_id.
  // Pengirim baru wajib mengirim ID persisten agar replay bersifat idempotent.
  const legacyHashInput = JSON.stringify({
    device_id: deviceId || null,
    measured_at: measuredAt,
    channels: channels.map(({ voltage, current }) => ({
      voltage: Number(voltage.toFixed(6)),
      current: current === null ? null : Number(current.toFixed(6)),
    })),
  });

  return {
    messageId: crypto.createHash('sha256').update(legacyHashInput).digest('hex'),
    idSource: 'legacy_hash',
  };
}

function decimalEquals(dbValue, inputValue) {
  if (dbValue === null || dbValue === undefined || inputValue === null || inputValue === undefined) {
    return (dbValue === null || dbValue === undefined) && (inputValue === null || inputValue === undefined);
  }
  return Number(dbValue).toFixed(6) === Number(inputValue).toFixed(6);
}

async function findExistingRecord(connection, messageId) {
  const [rows] = await connection.execute(
    `SELECT
       DATE_FORMAT(measured_at, '%Y-%m-%d %H:%i:%s') AS measured_at_text,
       ch1_voltage_mv, ch1_current_ma,
       ch2_voltage_mv, ch2_current_ma,
       ch3_voltage_mv, ch3_current_ma,
       ch4_voltage_mv, ch4_current_ma
     FROM mfc_history
     WHERE message_id = ?
     LIMIT 1`,
    [messageId]
  );
  return rows[0] || null;
}

function existingRecordMatches(existing, measuredAt, channels) {
  if (!existing || existing.measured_at_text !== measuredAt) return false;
  for (let index = 0; index < 4; index += 1) {
    const channelNumber = index + 1;
    if (!decimalEquals(existing[`ch${channelNumber}_voltage_mv`], channels[index].voltage)) return false;
    if (!decimalEquals(existing[`ch${channelNumber}_current_ma`], channels[index].current)) return false;
  }
  return true;
}

module.exports = async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store, max-age=0');
  res.setHeader('X-Content-Type-Options', 'nosniff');

  if (req.method !== 'POST') {
    res.setHeader('Allow', 'POST');
    return res.status(405).json({ success: false, message: 'Method not allowed' });
  }

  const secret = process.env.WEBHOOK_SECRET;
  if (!secret) {
    return res.status(503).json({ success: false, message: 'WEBHOOK_SECRET belum dikonfigurasi di Vercel' });
  }

  const authorization = String(req.headers.authorization || '');
  const suppliedToken = authorization.startsWith('Bearer ') ? authorization.slice(7) : '';
  const expectedBuffer = Buffer.from(secret);
  const suppliedBuffer = Buffer.from(suppliedToken);
  const tokenMatches = expectedBuffer.length === suppliedBuffer.length && crypto.timingSafeEqual(expectedBuffer, suppliedBuffer);
  if (!tokenMatches) {
    return res.status(401).json({ success: false, message: 'Unauthorized' });
  }

  const parsed = parsePayload(req.body);
  if (parsed.error) return res.status(400).json({ success: false, message: parsed.error });
  const data = parsed.data;

  const timestamp = data.timestamp ?? data.measurement_timestamp;
  let measuredAt;
  try {
    measuredAt = toWIBDateTime(timestamp);
  } catch (error) {
    return res.status(400).json({ success: false, message: 'Timestamp tidak valid atau tidak tersedia' });
  }

  const normalized = normalizeChannels(data.channels);
  if (normalized.error) {
    return res.status(400).json({ success: false, message: normalized.error, channel: normalized.channel ?? null });
  }
  const channels = normalized.channels;
  const deviceId = data.device_id ?? data.device ?? null;
  const resolvedId = resolveMessageId(data, measuredAt, channels, deviceId);
  if (resolvedId.error) return res.status(400).json({ success: false, message: resolvedId.error });

  const messageId = resolvedId.messageId;
  let connection;

  try {
    const requiredEnv = ['DB_HOST', 'DB_USER', 'DB_PASSWORD', 'DB_NAME'];
    const missingEnv = requiredEnv.filter((key) => !process.env[key]);
    if (missingEnv.length) {
      return res.status(503).json({
        success: false,
        message: 'Konfigurasi database belum lengkap',
        missing: missingEnv,
      });
    }

    connection = await mysql.createConnection({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: { rejectUnauthorized: true },
      connectTimeout: 10000,
    });
    await connection.query("SET time_zone = '+07:00'");

    const values = [
      messageId,
      measuredAt,
      channels[0].voltage, channels[0].current,
      channels[1].voltage, channels[1].current,
      channels[2].voltage, channels[2].current,
      channels[3].voltage, channels[3].current,
    ];

    try {
      await connection.execute(
        `INSERT INTO mfc_history (
          message_id, measured_at,
          ch1_voltage_mv, ch1_current_ma,
          ch2_voltage_mv, ch2_current_ma,
          ch3_voltage_mv, ch3_current_ma,
          ch4_voltage_mv, ch4_current_ma,
          status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'valid')`,
        values
      );

      console.log('MFC HISTORY INSERTED', { messageId, measuredAt, idSource: resolvedId.idSource });
      return res.status(200).json({
        success: true,
        ack: true,
        saved: true,
        duplicate: false,
        ack_status: 'stored',
        device_id: deviceId,
        record_id: messageId,
        message_id: messageId,
        measured_at: measuredAt,
        id_source: resolvedId.idSource,
      });
    } catch (insertError) {
      if (insertError.code !== 'ER_DUP_ENTRY' && insertError.errno !== 1062) throw insertError;

      const existing = await findExistingRecord(connection, messageId);
      if (!existing) throw insertError;

      if (!existingRecordMatches(existing, measuredAt, channels)) {
        console.error('MFC MESSAGE ID CONFLICT', { messageId, measuredAt });
        return res.status(409).json({
          success: false,
          ack: false,
          error_code: 'MESSAGE_ID_CONFLICT',
          message: 'record_id sudah ada tetapi isi pengukurannya berbeda. Periksa pembentukan ID pada ESP32.',
          record_id: messageId,
          measured_at: measuredAt,
        });
      }

      console.log('MFC HISTORY DUPLICATE ACKNOWLEDGED', { messageId, measuredAt });
      return res.status(200).json({
        success: true,
        ack: true,
        saved: false,
        duplicate: true,
        ack_status: 'already_stored',
        device_id: deviceId,
        record_id: messageId,
        message_id: messageId,
        measured_at: measuredAt,
        id_source: resolvedId.idSource,
      });
    }
  } catch (error) {
    console.error('MFC INGEST ERROR:', { message: error.message, code: error.code });
    return res.status(500).json({
      success: false,
      ack: false,
      message: 'Gagal menyimpan data ke database',
      error_code: error.code || null,
    });
  } finally {
    if (connection) {
      try {
        await connection.end();
      } catch (closeError) {
        console.error('MFC DATABASE CLOSE ERROR:', closeError.message);
      }
    }
  }
};

// Diekspor agar helper dapat diuji tanpa mengakses database.
module.exports._helpers = {
  toWIBDateTime,
  normalizeChannels,
  resolveMessageId,
  existingRecordMatches,
};
