const mysql = require("mysql2/promise");
const crypto = require("crypto");
const https = require("https");


// =====================================================
// SHARED CONNECTIONS (Vercel warm instances)
// =====================================================
// Reuse a small TiDB pool instead of opening a new TLS/TCP connection
// for every MQTT message. Each warm Vercel instance owns its own pool.
let tidbPool;

function getTidbPool() {
  if (!tidbPool) {
    const required = [
      "DB_HOST",
      "DB_USER",
      "DB_PASSWORD",
      "DB_NAME",
    ];

    const missing = required.filter((key) => !process.env[key]);
    if (missing.length > 0) {
      throw new Error(`Missing TiDB environment variables: ${missing.join(", ")}`);
    }

    tidbPool = mysql.createPool({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: {
        rejectUnauthorized: true,
      },

      waitForConnections: true,
      connectionLimit: 2,
      maxIdle: 1,
      idleTimeout: 5000,
      queueLimit: 20,
      connectTimeout: 10000,
      enableKeepAlive: true,
      keepAliveInitialDelay: 0,
    });
  }

  return tidbPool;
}

// Reuse HTTPS/TLS connections when publishing ACKs to EMQX.
const emqxHttpsAgent = new https.Agent({
  keepAlive: true,
  maxSockets: 4,
  maxFreeSockets: 2,
  timeout: 10000,
});

// =====================================================
// 1. KONVERSI TIMESTAMP KE DATETIME WIB
// =====================================================
function toWIBDateTime(timestamp) {
  let date;

  if (
    timestamp === undefined ||
    timestamp === null ||
    timestamp === ""
  ) {
    date = new Date();
  } else if (
    typeof timestamp === "number" ||
    !Number.isNaN(Number(timestamp))
  ) {
    const ts = Number(timestamp);
    date = new Date(
      ts < 1000000000000 ? ts * 1000 : ts
    );
  } else {
    let timeString = String(timestamp).trim();

    // Timestamp tanpa zona waktu dianggap WIB.
    if (
      !timeString.endsWith("Z") &&
      !/[+-]\d{2}:?\d{2}$/.test(timeString)
    ) {
      timeString += "+07:00";
    }

    date = new Date(timeString);
  }

  if (Number.isNaN(date.getTime())) {
    throw new Error("Invalid timestamp");
  }

  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Jakarta",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);

  const values = {};

  for (const part of parts) {
    values[part.type] = part.value;
  }

  return (
    `${values.year}-${values.month}-${values.day} ` +
    `${values.hour}:${values.minute}:${values.second}`
  );
}

// =====================================================
// 2. MEMBACA NILAI DARI BEBERAPA NAMA FIELD
// =====================================================
function getFirstValue(item, fields) {
  for (const field of fields) {
    if (
      item[field] !== undefined &&
      item[field] !== null &&
      item[field] !== ""
    ) {
      return item[field];
    }
  }

  return null;
}
// =====================================================
// 3. VALIDASI ID DAN 4 CHANNEL
// =====================================================
function resolveMessageId(data, measuredAt, channels, deviceId) {
  const recordId = String(data.record_id || "").trim();

  if (!recordId || recordId.length > 64 || !/^[A-Za-z0-9_-]+$/.test(recordId)) {
    return { error: "Invalid or missing record_id" };
  }

  return {
    messageId: recordId,
    idSource: "device"
  };
}

function normalizeChannels(channels) {
  if (!Array.isArray(channels) || channels.length !== 4) {
    return { error: "Payload must contain exactly 4 channels" };
  }

  const result = new Map();

  for (const item of channels) {
    if (!item || typeof item !== "object") {
      return { error: "Invalid channel object" };
    }

    const channel = Number(item.channel);

    if (!Number.isInteger(channel) || channel < 1 || channel > 4) {
      return { error: "Invalid channel number" };
    }

    if (result.has(channel)) {
      return { error: "Duplicate channel" };
    }

    const voltage = Number(item.voltage_mV ?? item.voltage_mv ?? item.voltage);
    const rawCurrent = item.current_mA ?? item.current_ma ?? item.current;
    const current = rawCurrent == null ? null : Number(rawCurrent);

    if (!Number.isFinite(voltage)) {
      return { error: "Invalid voltage" };
    }

    if (current !== null && !Number.isFinite(current)) {
      return { error: "Invalid current" };
    }

    result.set(channel, { voltage, current });
  }

  for (let channel = 1; channel <= 4; channel++) {
    if (!result.has(channel)) {
      return { error: `Missing channel ${channel}` };
    }
  }

  return {
    channels: [1, 2, 3, 4].map(channel => result.get(channel))
  };
}

// =====================================================
// 2B. MENGIRIM ACK KEMBALI KE ESP32 MELALUI EMQX
// =====================================================
function publishEmqxAck({ deviceId, recordId, ackStatus }) {
  const apiBase = String(process.env.EMQX_API_URL || "").trim().replace(/\/+$/, "");
  const appId = String(process.env.EMQX_APP_ID || "").trim();
  const appSecret = String(process.env.EMQX_APP_SECRET || "");
  const topicPrefix = String(
    process.env.EMQX_ACK_TOPIC_PREFIX || "mfc/ack"
  ).trim().replace(/^\/+|\/+$/g, "");

  if (!apiBase || !appId || !appSecret || !topicPrefix) {
    throw new Error("EMQX ACK environment variables are incomplete");
  }

  const publishUrl = new URL(`${apiBase}/publish`);
  if (publishUrl.protocol !== "https:") {
    throw new Error("EMQX_API_URL must use HTTPS");
  }

  const topic = `${topicPrefix}/${deviceId}`;
  const ackMessage = {
    ack: true,
    success: true,
    device_id: deviceId,
    record_id: recordId,
    ack_status: ackStatus,
  };

  const requestBody = Buffer.from(JSON.stringify({
    topic,
    qos: 1,
    retain: false,
    payload_encoding: "plain",
    payload: JSON.stringify(ackMessage),
  }));

  const authorization = Buffer.from(`${appId}:${appSecret}`).toString("base64");

  return new Promise((resolve, reject) => {
    const request = https.request(
      publishUrl,
      {
        method: "POST",
        headers: {
          Authorization: `Basic ${authorization}`,
          "Content-Type": "application/json",
          "Content-Length": requestBody.length,
        },
        agent: emqxHttpsAgent,
        timeout: 7000,
      },
      (response) => {
        const chunks = [];

        response.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
        response.on("end", () => {
          const responseBody = Buffer.concat(chunks).toString("utf8");
          const statusCode = response.statusCode || 0;

          // EMQX documents 200 as delivered to a subscriber.
          // 202 means there was no matching subscriber, so do not
          // report the transaction as fully acknowledged to the ESP32.
          if (statusCode !== 200) {
            reject(new Error(
              `EMQX publish failed (HTTP ${statusCode}): ${responseBody.slice(0, 300)}`
            ));
            return;
          }

          resolve({ topic, statusCode, responseBody });
        });
      }
    );

    request.on("error", reject);
    request.on("timeout", () => {
      request.destroy(new Error("EMQX publish request timed out"));
    });

    request.write(requestBody);
    request.end();
  });
}

// =====================================================
// 3. API HANDLER
// =====================================================
module.exports = async function handler(req, res) {

  // Hanya menerima POST.
  if (req.method !== "POST") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed",
    });
  }

  // ===================================================
  // 4. VALIDASI WEBHOOK SECRET
  // ===================================================
  const secret = process.env.WEBHOOK_SECRET;
  const token = req.headers.authorization;

  if (!secret || token !== `Bearer ${secret}`) {
    console.error("AUTHENTICATION FAILED");

    return res.status(401).json({
      success: false,
      message: "Unauthorized",
    });
  }

  let connection;
  const requestStartedAt = Date.now();

  try {

    // =================================================
    // 5. MEMBACA PAYLOAD
    // =================================================
    let data = req.body;

    if (typeof data === "string") {
      try {
        data = JSON.parse(data);
      } catch (error) {
        return res.status(400).json({
          success: false,
          message: "Invalid JSON payload",
        });
      }
    }

    if (!data || typeof data !== "object") {
      return res.status(400).json({
        success: false,
        message: "Invalid payload",
      });
    }

    // =================================================
    // 6. DIAGNOSTIK PAYLOAD
    // =================================================
    console.log("========== MFC PAYLOAD ==========");

    console.log({
      device: data.device,
      timestamp: data.timestamp,
      payloadKeys: Object.keys(data),
      channelsIsArray: Array.isArray(data.channels),
      channelsLength: data.channels?.length,
      channelFields: Array.isArray(data.channels)
        ? data.channels.map((item) => ({
            channel: item?.channel,
            fields:
              item && typeof item === "object"
                ? Object.keys(item)
                : [],
          }))
        : null,
    });

    console.log("=================================");

    // =================================================
    // 7. VALIDASI CHANNELS
    // =================================================
    if (!Array.isArray(data.channels)) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain a channels array",
        received_keys: Object.keys(data),
      });
    }

    if (data.channels.length !== 4) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain exactly 4 channels",
        received_channels: data.channels.length,
      });
    }

    // =================================================
    // 8. MEMPROSES DATA CH1 - CH4
    // =================================================
    const channelMap = new Map();

    for (const item of data.channels) {

      if (!item || typeof item !== "object") {
        return res.status(400).json({
          success: false,
          message: "Invalid channel object",
        });
      }

      const channel = Number(item.channel);

      // Menerima voltage atau voltage_mV.
      const voltageRaw = getFirstValue(item, [
        "voltage_mV",
        "voltage_mv",
        "voltage",
      ]);

      // Menerima current atau current_mA.
      const currentRaw = getFirstValue(item, [
        "current_mA",
        "current_ma",
        "current",
      ]);

      const voltage =
        voltageRaw === null
          ? NaN
          : Number(voltageRaw);

      const current =
        currentRaw === null
          ? null
          : Number(currentRaw);

      // Validasi nomor channel.
      if (
        !Number.isInteger(channel) ||
        channel < 1 ||
        channel > 4
      ) {
        console.error("INVALID CHANNEL:", item);

        return res.status(400).json({
          success: false,
          message: "Channel must be between 1 and 4",
          received_channel: item.channel,
        });
      }

      // Validasi tegangan.
      if (!Number.isFinite(voltage)) {
        console.error("INVALID VOLTAGE:", {
          channel,
          fields: Object.keys(item),
          value: voltageRaw,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid voltage value",
          channel,
          received_voltage: voltageRaw,
          available_fields: Object.keys(item),
        });
      }

      // Validasi arus jika tersedia.
      if (
        current !== null &&
        !Number.isFinite(current)
      ) {
        console.error("INVALID CURRENT:", {
          channel,
          value: currentRaw,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid current value",
          channel,
          received_current: currentRaw,
        });
      }

      // Cegah channel duplikat.
      if (channelMap.has(channel)) {
        return res.status(400).json({
          success: false,
          message: "Duplicate channel",
          channel,
        });
      }

      channelMap.set(channel, {
        voltage,
        current,
      });
    }

    // =================================================
    // 9. MEMASTIKAN SEMUA CHANNEL TERSEDIA
    // =================================================
    for (let channel = 1; channel <= 4; channel++) {
      if (!channelMap.has(channel)) {
        return res.status(400).json({
          success: false,
          message: `Missing channel ${channel}`,
        });
      }
    }

    const ch1 = channelMap.get(1);
    const ch2 = channelMap.get(2);
    const ch3 = channelMap.get(3);
    const ch4 = channelMap.get(4);

  // =================================================
// 10. VALIDASI TIMESTAMP
// =================================================
if (
  data.timestamp === undefined ||
  data.timestamp === null ||
  data.timestamp === ""
) {
  return res.status(400).json({
    success: false,
    message: "Timestamp is required",
    error_code: "MISSING_TIMESTAMP",
  });
}

let measuredAt;

try {
  measuredAt = toWIBDateTime(data.timestamp);
} catch (error) {
  return res.status(400).json({
    success: false,
    message: "Invalid timestamp",
    error: error.message,
    error_code: "INVALID_TIMESTAMP",
  });
}
// =================================================
// 10B. VALIDASI RECORD ID DARI ESP32
// =================================================
const recordId = String(data.record_id || "").trim();

if (
  !recordId ||
  recordId.length > 64 ||
  !/^[A-Za-z0-9_-]+$/.test(recordId)
) {
  return res.status(400).json({
    success: false,
    message: "Invalid or missing record_id",
    error_code: "INVALID_RECORD_ID",
    received_record_id: data.record_id || null,
  });
}

// Gunakan ID asli dari perangkat. Device ID dipakai untuk topic ACK.
const messageId = recordId;
const deviceId = String(data.device_id || "MFC-DAQ-001").trim();

if (!/^[A-Za-z0-9_-]{1,48}$/.test(deviceId)) {
  return res.status(400).json({
    success: false,
    ack: false,
    message: "Invalid device_id",
    error_code: "INVALID_DEVICE_ID",
  });
}

console.log("MFC RECORD CHECK:", {
  record_id: messageId,
  device: data.device,
  device_id: data.device_id,
  timestamp: data.timestamp,
  measuredAt: measuredAt,
  measurement_epoch: data.measurement_epoch,
  channels: {
    CH1: ch1,
    CH2: ch2,
    CH3: ch3,
    CH4: ch4
  }
});
    // =================================================
    // 11. AMBIL KONEKSI DARI POOL TIDB
    // =================================================
    const dbAcquireStartedAt = Date.now();
    connection = await getTidbPool().getConnection();

    console.log("TIDB POOL CONNECTION ACQUIRED:", {
      duration_ms: Date.now() - dbAcquireStartedAt,
    });

    // Atur zona waktu pada sesi yang dipinjam. Koneksi akan dikembalikan
    // ke pool setelah transaksi DB selesai, bukan ditutup setiap request.
    const dbSessionStartedAt = Date.now();
    await connection.query("SET time_zone = '+07:00'");

    console.log("TIDB SESSION READY:", {
      duration_ms: Date.now() - dbSessionStartedAt,
    });

// =================================================
// 12. INSERT KE MFC_HISTORY
// =================================================

const values = [
  messageId,
  measuredAt,

  ch1.voltage,
  ch1.current,

  ch2.voltage,
  ch2.current,

  ch3.voltage,
  ch3.current,

  ch4.voltage,
  ch4.current,
];

let saved = false;
let duplicate = false;
const dbOperationStartedAt = Date.now();

try {
  const [result] = await connection.execute(
    `INSERT INTO mfc_history (
      message_id,
      measured_at,
      ch1_voltage_mv,
      ch1_current_ma,
      ch2_voltage_mv,
      ch2_current_ma,
      ch3_voltage_mv,
      ch3_current_ma,
      ch4_voltage_mv,
      ch4_current_ma,
      status
    ) VALUES (
      ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'valid'
    )`,
    values
  );

  saved = result.affectedRows === 1;

} catch (error) {

  // Hanya tangani error duplicate key.
  if (
    error.code !== "ER_DUP_ENTRY" &&
    error.errno !== 1062
  ) {
    throw error;
  }

  // Ambil data lama dengan ID yang sama.
  const [rows] = await connection.execute(
    `SELECT
      CAST(measured_at AS CHAR) AS measured_at_text,
      ch1_voltage_mv,
      ch1_current_ma,
      ch2_voltage_mv,
      ch2_current_ma,
      ch3_voltage_mv,
      ch3_current_ma,
      ch4_voltage_mv,
      ch4_current_ma
    FROM mfc_history
    WHERE message_id = ?
    LIMIT 1`,
    [messageId]
  );

  if (rows.length === 0) {
    throw new Error(
      "Duplicate ID detected but existing record was not found"
    );
  }

  const existing = rows[0];

  // [PATCH] Toleransi kecil: data replay dari SD card dibaca ulang dari CSV
  // (6 desimal) sehingga bisa berbeda sangat kecil dari data live.
  // Tegangan (mV) memakai toleransi 0.01, arus (mA) 0.001.
  const sameValue = (a, b, tolerance = 0.001) => {
    if (a === null || b === null) {
      return a === null && b === null;
    }

    return Math.abs(Number(a) - Number(b)) <= tolerance;
  };

  const sameRecord =
    existing.measured_at_text === measuredAt &&
    sameValue(existing.ch1_voltage_mv, ch1.voltage, 0.01) &&
    sameValue(existing.ch1_current_ma, ch1.current) &&
    sameValue(existing.ch2_voltage_mv, ch2.voltage, 0.01) &&
    sameValue(existing.ch2_current_ma, ch2.current) &&
    sameValue(existing.ch3_voltage_mv, ch3.voltage, 0.01) &&
    sameValue(existing.ch3_current_ma, ch3.current) &&
    sameValue(existing.ch4_voltage_mv, ch4.voltage, 0.01) &&
    sameValue(existing.ch4_current_ma, ch4.current);

 if (!sameRecord) {
  console.error("MFC RECORD ID CONFLICT:", {
    messageId,
    incoming: {
      measuredAt,
      CH1: ch1,
      CH2: ch2,
      CH3: ch3,
      CH4: ch4
    },
    existing: {
      measuredAt: existing.measured_at_text,
      CH1: {
        voltage: existing.ch1_voltage_mv,
        current: existing.ch1_current_ma
      },
      CH2: {
        voltage: existing.ch2_voltage_mv,
        current: existing.ch2_current_ma
      },
      CH3: {
        voltage: existing.ch3_voltage_mv,
        current: existing.ch3_current_ma
      },
      CH4: {
        voltage: existing.ch4_voltage_mv,
        current: existing.ch4_current_ma
      }
    }
  });

  return res.status(409).json({
    success: false,
    ack: false,
    error_code: "MESSAGE_ID_CONFLICT",
    message: "Record ID exists with different data",
    message_id: messageId,
  });
}

  duplicate = true;
}

console.log("TIDB WRITE COMPLETE:", {
  record_id: messageId,
  saved,
  duplicate,
  duration_ms: Date.now() - dbOperationStartedAt,
});

// Data sudah committed (autocommit). Kembalikan koneksi pool sebelum
// menunggu panggilan HTTPS ke EMQX agar tidak menahan slot database.
if (connection) {
  connection.release();
  connection = null;
}

// =================================================
// 13. TERBITKAN MQTT ACK SETELAH DATA AMAN DI TIDB
// =================================================

console.log("MFC HISTORY RESULT:", {
  messageId,
  measuredAt,
  saved,
  duplicate,
});

// ACK juga dikirim untuk duplicate yang sudah diverifikasi identik.
// Konflik record_id sudah return 409 di atas, jadi tidak pernah mendapat ACK sukses.
const ackStatus = duplicate ? "already_stored" : "stored";
const ackPublishStartedAt = Date.now();

try {
  const ackPublish = await publishEmqxAck({
    deviceId,
    recordId: messageId,
    ackStatus,
  });

  console.log("MFC MQTT ACK PUBLISHED:", {
    topic: ackPublish.topic,
    device_id: deviceId,
    record_id: messageId,
    ack_status: ackStatus,
    emqx_http_status: ackPublish.statusCode,
    duration_ms: Date.now() - ackPublishStartedAt,
  });
} catch (ackError) {
  console.error("MFC MQTT ACK PUBLISH FAILED:", {
    device_id: deviceId,
    record_id: messageId,
    message: ackError.message,
  });

  // Data mungkin sudah tersimpan di TiDB. ESP32 akan mengirim ulang record
  // yang sama; jalur duplicate di atas akan memeriksa data lalu mencoba ACK lagi.
  return res.status(502).json({
    success: false,
    ack: false,
    saved,
    duplicate,
    device_id: deviceId,
    record_id: messageId,
    message: "Data processed but MQTT ACK could not be delivered",
    error_code: "EMQX_ACK_PUBLISH_FAILED",
  });
}

// Jika data sudah pernah tersimpan dan isinya sama.
if (duplicate) {
  const processingDuration = Date.now() - requestStartedAt;
  console.log("MFC REQUEST COMPLETE:", {
    record_id: messageId,
    duplicate: true,
    processing_duration_ms: processingDuration,
  });

  return res.status(200).json({
    success: true,
    ack: true,
    saved: false,
    duplicate: true,
    ack_status: "already_stored",
    device: data.device || null,
    device_id: deviceId,
    record_id: messageId,
    message_id: messageId,
    measured_at: measuredAt,
    message: "Duplicate data already stored",
    processing_duration_ms: processingDuration,
  });
}

// Jika data baru berhasil disimpan.
const processingDuration = Date.now() - requestStartedAt;
console.log("MFC REQUEST COMPLETE:", {
  record_id: messageId,
  duplicate: false,
  processing_duration_ms: processingDuration,
});

return res.status(200).json({
  success: true,
  ack: true,
  saved: true,
  duplicate: false,
  ack_status: "stored",
  device: data.device || null,
  device_id: deviceId,
  record_id: messageId,
  message_id: messageId,
  measured_at: measuredAt,

  channels: {
    CH1: ch1,
    CH2: ch2,
    CH3: ch3,
    CH4: ch4,
  },
  processing_duration_ms: processingDuration,
});


  } catch (error) {

    // =================================================
    // 14. ERROR HANDLING
    // =================================================
    console.error("MFC INGEST ERROR:", {
      message: error.message,
      code: error.code,
      processing_duration_ms: requestStartedAt
        ? Date.now() - requestStartedAt
        : null,
      stack: error.stack,
    });

    return res.status(500).json({
      success: false,
      message: "Failed to save data",
      error: error.message,
      error_code: error.code || null,
    });

  } finally {

    // =================================================
    // 15. MENGEMBALIKAN KONEKSI KE POOL
    // =================================================
    if (connection) {
      try {
        connection.release();
      } catch (releaseError) {
        console.error(
          "DATABASE RELEASE ERROR:",
          releaseError.message
        );
      }
    }
  }
}


// =====================================================
// EXPORT HELPER UNTUK UNIT TEST
// =====================================================
module.exports._helpers = {
  toWIBDateTime,
  resolveMessageId,
  normalizeChannels
};
